NIDH FastAPI publisher confirmation fix

Root cause: Pika BlockingChannel.basic_publish() returns None on success.
With confirm_delivery() enabled, publishing waits for RabbitMQ confirmation;
a negative confirmation or unroutable publish raises an exception.

Replace only NIDH_Project/app/nidh/api.py with app/nidh/api.py from this ZIP.
Do not change other files, volumes or existing Compose YAML.

PowerShell from NIDH_Project:
  docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml up -d --build api
  docker compose -f compose.yaml -f compose.yugabyte.yaml -f compose.app.yaml logs --tail 35 api
  py .\scripts\demo_client.py --count 20 --seed 42

Because original publisher likely sent records before its erroneous check,
check batch ledger and record counts instead of assuming nothing was stored.
Use only synthetic data.
