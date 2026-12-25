# Airflow & Environment Setup (No Secrets)

## 1. Network Mapping (WSL → Cloudera QuickStart VM)
Add the Cloudera QuickStart VM's Host-Only IP to `/etc/hosts` in WSL so WebHDFS DataNode redirects (`quickstart.cloudera:50075`) and Hive/SSH resolve consistently:

```bash
echo "192.168.56.101 quickstart.cloudera" | sudo tee -a /etc/hosts
```

Verify connectivity from WSL:
```bash
nc -zv -w 3 localhost 5432
curl -s -o /dev/null -w "WebHDFS HTTP %{http_code}\n" \
  "http://quickstart.cloudera:50070/webhdfs/v1/?op=LISTSTATUS&user.name=cloudera"
```

## 2. Python Dependencies in Airflow Virtualenv (WSL)
```bash
pip install psycopg2-binary requests
```

## 3. Airflow Connections (Configured in Airflow UI → Admin → Connections)
Do **not** commit real passwords to Git. Configure these three Connection IDs in Airflow:

| Connection Id | Connection Type | Host | Port | Schema / DB | Login | Password |
|---|---|---|---|---|---|---|
| `shopstream_postgres` | `postgres` | `localhost` | `5432` | `shopstream` | `postgres` | `<your-pg-password>` |
| `cloudera_webhdfs` | `generic` (or `http`) | `quickstart.cloudera` | `50070` | *(blank)* | `cloudera` | *(blank)* |
| `cloudera_ssh` | `generic` (or `ssh`) | `quickstart.cloudera` | `22` | *(blank)* | `cloudera` | `<your-vm-password>` |

## 4. Start Airflow Pointing to This Repo's DAGs Folder
In WSL (with your Airflow virtualenv activated):

```bash
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER="/mnt/d/Programming/Data Eng ZUU Crew/Bootcamp 02/capstone 01/Capstone/shopstream-capstone/student_submission/airflow/dags"
airflow standalone
```

Open `http://localhost:8080`, unpause **`shopstream_pipeline`**, and trigger a run.
Run logs are saved automatically to `student_submission/logs/`.

