# depot-decide (Condense transform)

Reads the state documents written by `depot-state` and, every minute of event
time, writes one **decision document**: who charges on which charger at what
power and why (reason codes), who is at risk of missing departure, what
first-come-first-served would have done from the same situation (the
counterfactual), and the depot's resilience headroom. Python 3.12, one
dependency (confluent-kafka). Entry point: `python main.py`.

## Settings (ENVs)

| ENV | Required | Example | Meaning |
|---|---|---|---|
| BOOTSTRAP_SERVERS | yes | 20.219.168.118:9093 | Where the Kafka broker is |
| SECURITY_PROTOCOL | no | SASL_PLAINTEXT | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL |
| SASL_MECHANISM | with SASL | SCRAM-SHA-512 | Login method |
| SASL_USERNAME | with SASL | chameleon | Kafka user |
| SASL_PASSWORD | with SASL | (secret) | Kafka password. Mark as masked |
| INPUT_TOPIC | yes | chameleon_bsafe_state | State documents to read |
| DECISIONS_TOPIC | yes | chameleon_bsafe_decisions | Decision documents out |
| DEAD_TOPIC | yes | chameleon_bsafe_dead | Unreadable messages out, with the reason |
| GROUP_ID | no | chameleon_depot_decide | Reader name (must start with chameleon_ on the sandbox) |
| OFFSET_RESET | no | earliest | Where to start on the first run |
| DECIDE_EVERY_S | no | 60 | Seconds of event time between decisions (a charger fault or cap change decides at once) |
| PROJECT_EVERY_S | no | 300 | How often the FIFO-vs-Bsafe projection is recomputed |
| HEADROOM_EVERY_S | no | 900 | How often resilience headroom is recomputed |
| DEFAULT_CAP_KW | no | 380 | Power cap used until a grid message arrives |

## What you should see in the logs

    starting: in=chameleon_bsafe_state decisions=chameleon_bsafe_decisions ...
    stats: read=900 decisions=14 projections=3 headrooms=1 bad=0 avg_decision_ms=9.8 buses=40
