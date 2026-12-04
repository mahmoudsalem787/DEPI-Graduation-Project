.PHONY: up down topics replay sim spark notifier dbt test
up:        ; docker compose up -d
down:      ; docker compose down
topics:    ; ./kafka/create_topics.sh
replay:    ; python producer/replay_cic.py --only tuesday --speed 0
sim:       ; python producer/fw_simulator.py --rate 20 --inject-every 60
spark:     ; python spark/run.py
notifier:  ; python detection/telegram_notifier.py
dbt:       ; set -a; . ./.env; set +a; cd dbt && dbt run --profiles-dir . && dbt test --profiles-dir .
test:      ; pytest -q
