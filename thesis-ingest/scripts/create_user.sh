read -rsp "Airflow password: " AIRFLOW_PASSWORD
echo

docker compose -f docker-compose.airflow.yml exec airflow \
  airflow users create \
  --username leon \
  --firstname Leon \
  --lastname User \
  --role Admin \
  --email leon@example.com \
  --password "$AIRFLOW_PASSWORD"

unset AIRFLOW_PASSWORD