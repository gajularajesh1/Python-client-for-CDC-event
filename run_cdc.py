import json
from dotenv import load_dotenv
from auth.auth import SalesforceAuth
from pubsub.pubsub_client import PubSubClient
from orchestrator.checkpoints import ReplayStore

load_dotenv()  # loads SF_CLIENT_ID, etc., from .env

def main():
    # 1. Auth
    auth = SalesforceAuth()
    token = auth.get_token()
    print("Access token acquired ✅")

    # 2. Load Avro schema
    with open("orchestrator/avro_schemas/account_change_event_schema.json") as f:
        account_schema = json.load(f)

    schema_map = {"/data/AccountChangeEvent": account_schema}
    replay_store = ReplayStore()

    # 3. Start subscriber
    client = PubSubClient(auth, schema_map, replay_store)
    print("Subscribing to /data/AccountChangeEvent ...")
    client.subscribe("/data/AccountChangeEvent")

if __name__ == "__main__":
    main()
