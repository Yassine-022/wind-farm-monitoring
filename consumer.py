"""
mqtt_consumer.py - Etape 6 (version finale) : MQTT + validation JSON + Redis Streams

Se connecte a Mosquitto, s'abonne aux 3 topics des turbines, valide chaque
message JSON, puis ajoute chaque message VALIDE dans le Redis Stream
'windfarm:stream' (commande XADD). Les messages rejetes ne vont JAMAIS dans Redis.

Fonctionnement :
- un message valide ET prepare entre dans une file d'attente en memoire (pending)
  et n'en sort qu'APRES un XADD reussi ;
- si un XADD a un resultat incertain (timeout), on verifie les dernieres entrees
  du Stream avant de renvoyer le message, pour eviter un doublon ;
- une erreur imprevue AVANT l'entree en file (validation ou preparation) n'est pas
  recuperable : le message n'est pas stocke, mais il est compte (errors) et signale.
- une erreur pendant l'AJOUT en file (file pleine ou erreur inattendue) est comptee
  'lost' : l'egalite valid = stored + lost + pending reste verifiable a l'arret.
Limites : ce n'est pas une garantie "zero perte". Tant que le programme tourne,
toute perte est comptee et signalee. La file pending est en memoire : elle est perdue
si le programme est tue brutalement.
"""

import os
import json
import math
import sys
import time
from collections import Counter, defaultdict, deque
from datetime import datetime

import paho.mqtt.client as mqtt
import redis
from prometheus_client import Counter as PrometheusCounter, Gauge, start_http_server
from redis.backoff import NoBackoff
from redis.retry import Retry

# ---------- Configuration MQTT ----------
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = 1883
MQTT_KEEPALIVE = 60
CLIENT_ID = "windfarm-consumer"
QOS = 1

TOPIC_PREFIX = "wind/turbine/data/"
TURBINES = ["T101", "T102", "T103"]
TOPICS = [TOPIC_PREFIX + t for t in TURBINES]

# ---------- Configuration Redis ----------
REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = 6379
REDIS_DB = 0
STREAM_NAME = "windfarm:stream"
REDIS_RETRY_INTERVAL = 5    # secondes entre 2 tentatives si Redis est indisponible
MAX_PENDING = 10000         # taille max de la file d'attente en memoire
DUPLICATE_CHECK_DEPTH = 10  # nb d'entrees verifiees pour eviter un doublon apres un timeout

# Champs attendus (noms EXACTS des donnees du professeur)
REQUIRED_KEYS = ["turbine_id", "# row", "data"]
DATE_FIELD = "# Date and time"
NUMERIC_FIELDS = ["Wind speed (m/s)", "Energy Export (kWh)", "Power (kW)"]
DATE_FORMAT = "%Y-%m-%d %H:%M:%S.%f"  # ex : 2026-11-21 14:52:09.747

# Compteurs par turbine : received / valid / rejected / errors / stored / lost
stats = defaultdict(Counter)

# ---------- Prometheus metrics ----------
PROMETHEUS_HOST = os.getenv("PROMETHEUS_HOST", "127.0.0.1")
PROMETHEUS_PORT = 8000

messages_received_metric = PrometheusCounter(
    "windfarm_messages_received_total",
    "Total MQTT messages received by the consumer",
    ["turbine_id"],
)
messages_valid_metric = PrometheusCounter(
    "windfarm_messages_valid_total",
    "Total messages that passed validation",
    ["turbine_id"],
)
messages_rejected_metric = PrometheusCounter(
    "windfarm_messages_rejected_total",
    "Total messages rejected by validation",
    ["turbine_id"],
)
messages_errors_metric = PrometheusCounter(
    "windfarm_messages_errors_total",
    "Total unexpected message-processing errors",
    ["turbine_id"],
)
messages_stored_metric = PrometheusCounter(
    "windfarm_messages_stored_total",
    "Total messages successfully stored in Redis Streams",
    ["turbine_id"],
)
messages_lost_metric = PrometheusCounter(
    "windfarm_messages_lost_total",
    "Total valid messages lost before entering the pending queue",
    ["turbine_id"],
)
pending_messages_metric = Gauge(
    "windfarm_pending_messages",
    "Current number of messages waiting to be stored in Redis",
    ["turbine_id"],
)

for _turbine in TURBINES:
    pending_messages_metric.labels(turbine_id=_turbine).set(0)


def update_pending_metrics():
    """Update Prometheus gauges with the current pending queue size per turbine."""
    pending_by_turbine = Counter(item["turbine_id"] for item in pending)
    for turbine in TURBINES:
        pending_messages_metric.labels(turbine_id=turbine).set(
            pending_by_turbine[turbine]
        )

# Client Redis (la vraie connexion n'est ouverte qu'a la premiere commande)
redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    db=REDIS_DB,
    decode_responses=True,
    socket_connect_timeout=2,     # attente max pour se connecter
    socket_timeout=3,             # attente max d'une reponse
    retry=Retry(NoBackoff(), 0),  # pas de reessai cache dans redis-py : c'est NOTRE code qui decide
)

# Messages valides pas encore enregistres dans Redis (file d'attente en memoire)
pending = deque()
redis_state = {
    "down": False,       # Redis est-il considere comme indisponible ?
    "uncertain": False,  # le dernier XADD a echoue : a-t-il quand meme abouti ? (on ne sait pas)
    "last_try": 0.0,     # heure du dernier echec (pour espacer les tentatives)
}


# ---------- Validation ----------
class ValidationError(Exception):
    """Message reellement malforme : il sera rejete."""


def is_number(value):
    """True si value est un nombre fini (int ou float). Les booleens sont exclus."""
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def parse_and_validate(topic, raw_payload):
    """
    Convertit le payload JSON en dictionnaire Python et le valide.
    Retourne (message, null_fields).
    Leve ValidationError si le message est malforme.
    Le message n'est JAMAIS modifie.
    """
    # 1. Le JSON est-il valide ?
    try:
        message = json.loads(raw_payload)
    except ValueError as err:  # JSONDecodeError et UnicodeDecodeError
        raise ValidationError(f"invalid JSON ({err})") from err

    if not isinstance(message, dict):
        raise ValidationError("JSON root is not an object")

    # 2. Champs de premier niveau
    for key in REQUIRED_KEYS:
        if key not in message:
            raise ValidationError(f"missing field '{key}'")

    # 3. turbine_id correspond-il a la turbine du topic ?
    expected_id = topic.rsplit("/", 1)[-1]
    if message["turbine_id"] != expected_id:
        raise ValidationError(
            f"turbine_id {message['turbine_id']!r} does not match topic '{topic}'"
        )

    # 4. '# row' doit etre un entier
    row = message["# row"]
    if not isinstance(row, int) or isinstance(row, bool):
        raise ValidationError(f"'# row' must be an integer, got {row!r}")

    # 5. 'data' doit etre un objet
    data = message["data"]
    if not isinstance(data, dict):
        raise ValidationError("'data' must be an object")

    # 6. La date est obligatoire et doit avoir le bon format
    if DATE_FIELD not in data:
        raise ValidationError(f"missing field '{DATE_FIELD}' in data")
    date_value = data[DATE_FIELD]
    if not isinstance(date_value, str):
        raise ValidationError(f"'{DATE_FIELD}' must be a string, got {date_value!r}")
    try:
        datetime.strptime(date_value, DATE_FORMAT)
    except ValueError as err:
        raise ValidationError(f"invalid date {date_value!r} in '{DATE_FIELD}'") from err

    # 7. Champs numeriques : nombre OU null (null = normal, on le garde)
    null_fields = []
    for field in NUMERIC_FIELDS:
        if field not in data:
            raise ValidationError(f"missing field '{field}' in data")
        value = data[field]
        if value is None:
            null_fields.append(field)
        elif not is_number(value):
            raise ValidationError(f"'{field}' must be a number or null, got {value!r}")

    return message, null_fields


# ---------- Redis ----------
def check_redis():
    """Test de connexion (PING). Arrete le programme avec un message clair si Redis ne repond pas."""
    try:
        redis_client.ping()
    except redis.RedisError as err:
        print(f"[REDIS] ERROR: cannot connect to Redis at {REDIS_HOST}:{REDIS_PORT} (db {REDIS_DB}) -> {err}")
        print("[REDIS] Check that the 'redis' container is running (docker ps).")
        sys.exit(1)
    print(f"[REDIS] Connected successfully ({REDIS_HOST}:{REDIS_PORT}, db {REDIS_DB}) - PING OK")


def build_stream_fields(msg):
    """Prepare les champs de l'entree Redis. Le message original n'est pas modifie."""
    return {
        "turbine_id": msg["turbine_id"],
        "row": str(msg["# row"]),
        "timestamp": msg["data"][DATE_FIELD],
        "payload": json.dumps(msg),  # JSON original complet
    }


def total_stored():
    """Nombre total de messages enregistres dans Redis depuis le demarrage."""
    return sum(s["stored"] for s in stats.values())


def already_in_stream(fields):
    """
    True si ce message figure deja parmi les dernieres entrees du Stream.
    Evite un doublon quand un XADD a reussi mais que la reponse de Redis
    n'est jamais arrivee (timeout).
    """
    last_entries = redis_client.xrevrange(STREAM_NAME, count=DUPLICATE_CHECK_DEPTH)
    return any(existing == fields for _entry_id, existing in last_entries)


def flush_pending(force=False):
    """
    Envoie dans Redis (XADD) les messages en attente, du plus ancien au plus recent.
    Un message ne quitte la file QU'APRES un XADD reussi.
    S'arrete a la premiere erreur : les messages restent en memoire pour la prochaine tentative.
    Si Redis est en panne, on n'essaie qu'une fois toutes les REDIS_RETRY_INTERVAL secondes
    (sauf si force=True) pour ne pas ralentir la reception MQTT.
    """
    if not pending:
        return

    if redis_state["down"] and not force:
        if time.monotonic() - redis_state["last_try"] < REDIS_RETRY_INTERVAL:
            return

    while pending:
        fields = pending[0]  # le plus ancien, SANS l'enlever
        try:
            if redis_state["uncertain"] and already_in_stream(fields):
                # Le XADD precedent avait en fait reussi : on ne le refait pas
                print(
                    f"[REDIS] Duplicate avoided: {fields['turbine_id']} row {fields['row']} "
                    f"was already in the stream"
                )
            else:
                redis_client.xadd(STREAM_NAME, fields)  # pas de MAXLEN : aucune suppression
        except redis.RedisError as err:
            redis_state["uncertain"] = True  # on ne sait pas si ce XADD a abouti
            redis_state["last_try"] = time.monotonic()
            if redis_state["down"]:
                print(f"[REDIS] Still unavailable ({len(pending)} message(s) waiting in memory)")
            else:
                redis_state["down"] = True
                print(f"[REDIS] ERROR: cannot write to '{STREAM_NAME}' -> {err}")
                print("[REDIS] Messages are kept in memory and will be sent automatically when Redis is back")
            return

        redis_state["uncertain"] = False
        pending.popleft()  # enleve de la file SEULEMENT apres un succes
        stats[fields["turbine_id"]]["stored"] += 1
        messages_stored_metric.labels(turbine_id=fields["turbine_id"]).inc()
        update_pending_metrics()

    if redis_state["down"]:
        redis_state["down"] = False
        print("[REDIS] Connection restored, all waiting messages have been sent")


def store_message(fields):
    """
    Le message entre D'ABORD dans la file, ENSUITE on tente l'envoi.
    - Erreur pendant l'AJOUT en file (file pleine ou erreur inattendue) : le message
      n'est pas en file, il est compte 'lost' et signale. Ainsi, tout message valide
      a un sort connu : stored, lost ou encore en file (pending).
    - Erreur pendant l'ENVOI : le message est deja en file, il y reste.
    Retourne un texte d'etat pour l'affichage.
    """
    queued = False
    reason = ""
    try:
        if len(pending) >= MAX_PENDING:
            reason = f"memory queue full ({MAX_PENDING})"
        else:
            pending.append(fields)  # 1) d'abord en file
            queued = True
            update_pending_metrics()
    except Exception as err:
        reason = f"could not add the message to the memory queue ({err!r})"

    if not queued:
        stats[fields["turbine_id"]]["lost"] += 1  # compte UNE seule fois, ici
        messages_lost_metric.labels(turbine_id=fields["turbine_id"]).inc()
        return f"[REDIS] ERROR: {reason}, message LOST"

    try:
        flush_pending()  # 2) ensuite seulement, on tente l'envoi
    except Exception as err:  # le message est deja en file : il sera renvoye plus tard
        return f"[REDIS] UNEXPECTED ERROR ({err!r}) - message kept in memory ({len(pending)} waiting)"

    if pending:
        return f"[REDIS] waiting, {len(pending)} message(s) kept in memory"
    return f"[REDIS] stored (total: {total_stored()})"


# ---------- Callbacks MQTT (API VERSION2 de Paho 2.x) ----------
def on_connect(client, userdata, flags, reason_code, properties):
    """Appelee quand la connexion au broker est terminee (ou refusee)."""
    if reason_code.is_failure:
        print(f"[MQTT] Connection refused: {reason_code}")
        return

    print("[MQTT] Connected successfully")

    # On s'abonne ICI : apres une reconnexion automatique,
    # les abonnements sont refaits automatiquement.
    for topic in TOPICS:
        result, _mid = client.subscribe(topic, qos=QOS)
        if result == mqtt.MQTT_ERR_SUCCESS:
            print(f"[MQTT] Subscribed to {topic}")
        else:
            print(f"[MQTT] ERROR: subscription to {topic} failed (code {result})")


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    """Appelee quand la connexion est perdue ou fermee."""
    if reason_code == 0:
        print("[MQTT] Disconnected (normal)")
    else:
        print(f"[MQTT] Connection lost ({reason_code}). Automatic reconnection in progress...")


def payload_preview(raw_payload, length=100):
    """Debut du payload sur une seule ligne, pour les logs."""
    return " ".join(raw_payload[:length].decode("utf-8", errors="replace").split())


def process_message(message, turbine):
    """
    Traite un message : validation, preparation, puis stockage dans Redis.
    Le compteur 'received' est deja incremente par on_message().
    Chaque message est classe UNE seule fois : valid, rejected ou errors.
    """
    # --- 1. Validation + preparation. Un message rejete sort ICI : il n'atteint jamais Redis ---
    # Limite : une erreur inattendue dans ce bloc arrive AVANT l'entree en file. Le message n'est
    # donc pas stocke (il est perdu), mais il est compte dans 'errors' et signale dans les logs.
    try:
        msg, null_fields = parse_and_validate(message.topic, message.payload)
        fields = build_stream_fields(msg)
    except ValidationError as err:
        stats[turbine]["rejected"] += 1
        messages_rejected_metric.labels(turbine_id=turbine).inc()
        print(f"[VALIDATION] REJECTED {turbine} | {err}")
        print(f"[VALIDATION] Payload: {payload_preview(message.payload)}")
        return
    except Exception as err:  # bug inattendu : compte a part, jamais silencieux
        stats[turbine]["errors"] += 1
        messages_errors_metric.labels(turbine_id=turbine).inc()
        print(f"[ERROR] {turbine} | unexpected error while preparing the message: {err!r}")
        print(f"[ERROR] Message NOT stored. Payload: {payload_preview(message.payload)}")
        return

    stats[turbine]["valid"] += 1
    messages_valid_metric.labels(turbine_id=turbine).inc()

    # --- 2. Stockage : store_message() met le message en file AVANT d'essayer l'envoi,
    #        et compte 'lost' si l'ajout en file echoue : valid = stored + lost + pending ---
    redis_status = store_message(fields)

    nulls = f" | null: {', '.join(null_fields)}" if null_fields else ""
    print(f"[RECEIVED] {turbine} | Row: {msg['# row']} | [VALIDATION] valid{nulls} | {redis_status}")


def on_message(client, userdata, message):
    """
    Callback MQTT. Dernier filet de securite : une exception non geree ici ferait
    planter le Consumer. Regle maintenue : received = valid + rejected + errors.
    """
    turbine = message.topic.rsplit("/", 1)[-1]
    stats[turbine]["received"] += 1
    messages_received_metric.labels(turbine_id=turbine).inc()
    try:
        process_message(message, turbine)
    except Exception as err:
        s = stats[turbine]
        if s["valid"] + s["rejected"] + s["errors"] < s["received"]:
            # Message pas encore classe : on le compte ici, une seule fois
            s["errors"] += 1
            messages_errors_metric.labels(turbine_id=turbine).inc()
            print(f"[ERROR] {turbine} | unexpected error in on_message: {err!r}")
            print(f"[ERROR] Message NOT stored. Payload: {payload_preview(message.payload)}")
        else:
            # Message deja classe (valid, rejected ou errors) : pas de double comptage
            print(f"[ERROR] {turbine} | unexpected error after the message was already counted: {err!r}")


def print_summary():
    """Resume affiche a l'arret du Consumer, avec verification explicite des deux egalites."""
    pending_by_turbine = Counter(f["turbine_id"] for f in pending)

    print("[SYSTEM] Summary per turbine:")
    for turbine in sorted(stats):
        s = stats[turbine]
        print(
            f"[SYSTEM]   {turbine}: received={s['received']} valid={s['valid']} "
            f"rejected={s['rejected']} errors={s['errors']} stored={s['stored']} "
            f"lost={s['lost']} pending={pending_by_turbine[turbine]}"
        )

    print("[SYSTEM] Consistency check:")
    all_ok = True
    for turbine in sorted(stats):
        s = stats[turbine]
        classified = s["valid"] + s["rejected"] + s["errors"]
        accounted = s["stored"] + s["lost"] + pending_by_turbine[turbine]
        ok1 = s["received"] == classified
        ok2 = s["valid"] == accounted
        all_ok = all_ok and ok1 and ok2
        r1 = "OK" if ok1 else f"MISMATCH ({s['received']} != {classified})"
        r2 = "OK" if ok2 else f"MISMATCH ({s['valid']} != {accounted})"
        print(f"[SYSTEM]   {turbine}: received=valid+rejected+errors {r1} | valid=stored+lost+pending {r2}")
    if not all_ok:
        print("[SYSTEM] WARNING: inconsistent counters (a gap of 1 is possible if Ctrl+C hit while a message was being processed)")

    print(f"[SYSTEM] Total stored in Redis ('{STREAM_NAME}'): {total_stored()}")

    lost = sum(s["lost"] for s in stats.values())
    errors = sum(s["errors"] for s in stats.values())
    if pending:
        print(f"[REDIS] WARNING: {len(pending)} valid message(s) could NOT be stored (Redis unavailable)")
    if lost:
        print(f"[REDIS] WARNING: {lost} valid message(s) were LOST (memory queue full or queue error)")
    if errors:
        print(f"[SYSTEM] WARNING: {errors} message(s) hit an unexpected error (see [ERROR] lines above)")


# ---------- Programme principal ----------
def main():
    print("[SYSTEM] Starting consumer...")

    # Redis d'abord : inutile de recevoir des messages si on ne peut pas les stocker
    check_redis()

    # Expose les metriques pour que Prometheus puisse les recuperer via HTTP.
    start_http_server(PROMETHEUS_PORT, addr=PROMETHEUS_HOST)
    print(f"[PROMETHEUS] Metrics available at http://localhost:{PROMETHEUS_PORT}/metrics")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # Reconnexion automatique : attend 1 s, puis 2 s, 4 s... jusqu'a 30 s max
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    try:
        client.connect(MQTT_HOST, MQTT_PORT, keepalive=MQTT_KEEPALIVE)
    except OSError as err:
        print(f"[MQTT] ERROR: cannot reach broker at {MQTT_HOST}:{MQTT_PORT} -> {err}")
        print("[MQTT] Check that the 'mosquitto' container is running (docker ps).")
        sys.exit(1)

    try:
        client.loop_forever()  # boucle bloquante : gere reception et reconnexion
    except KeyboardInterrupt:
        print("\n[SYSTEM] Ctrl+C detected, stopping consumer...")
    finally:
        # Chaque etape est protegee : le resume doit s'afficher quoi qu'il arrive
        try:
            client.disconnect()
        except Exception as err:
            print(f"[MQTT] ERROR during disconnect: {err!r}")
        try:
            flush_pending(force=True)  # derniere tentative d'envoi des messages en attente
        except Exception as err:
            print(f"[REDIS] ERROR during final flush: {err!r}")
        print_summary()
        print("[SYSTEM] Consumer stopped")


if __name__ == "__main__":
    main()