import os
import time
import requests
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

TOKEN_URL = "https://login.salesforce.com/services/oauth2/token"


class SalesforceAuth:
    """
    Handles Salesforce authentication using the Username–Password OAuth flow.
    Returns a Bearer access token usable with Salesforce Pub/Sub API.
    """

    def __init__(self):
        self.client_id = os.getenv("SF_CLIENT_ID")
        self.client_secret = os.getenv("SF_CLIENT_SECRET")
        self.username = os.getenv("SF_USERNAME")
        self.password = os.getenv("SF_PASSWORD")
        self.access_token = None
        self.instance_url = None
        self.id_url = None
        self.org_id = None  # The tenant ID (Org ID)
        self.expires_at = 0

        if not all([self.client_id, self.client_secret, self.username, self.password]):
            raise ValueError(
                "Missing Salesforce credentials. "
                "Please set SF_CLIENT_ID, SF_CLIENT_SECRET, SF_USERNAME, and SF_PASSWORD in your .env file."
            )

    def fetch_token(self):
        """Request a new Salesforce access token using Username–Password flow."""
        print("🔑 Requesting new Salesforce access token...")

        data = {
            "grant_type": "password",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "username": self.username,
            "password": self.password,
        }

        try:
            response = requests.post(TOKEN_URL, data=data, timeout=10)
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            print(f"❌ Salesforce token request failed: {e}")
            raise

        token_data = response.json()
        # Example:
        # {
        #   "access_token": "...",
        #   "instance_url": "https://ap16.salesforce.com",
        #   "id": "https://login.salesforce.com/id/00D5g00000A3wkG/0055g00000CcctGAAR"
        # }

        self.access_token = token_data.get("access_token")
        self.instance_url = token_data.get("instance_url")
        self.id_url = token_data.get("id")
        self.expires_at = time.time() + token_data.get("expires_in", 3600)

        # ✅ Auto-extract Org ID (tenantid) from ID URL
        if self.id_url:
            try:
                parts = self.id_url.split("/")
                if len(parts) >= 6:
                    self.org_id = parts[-2]
            except Exception:
                self.org_id = None

        # 🧩 Optional: hardcode your Org ID if auto-extraction fails
        if not self.org_id:
            # You can hardcode your Org ID here
            # Example: self.org_id = "00D5g00000A3wkG"
            self.org_id = "00D5g00000A3wkG"  # Replace with your real Org ID

        if not self.access_token:
            raise ValueError(f"❌ Token not received: {token_data}")

        print(f"✅ Salesforce access token acquired.")
        print(f"   Instance URL: {self.instance_url}")
        print(f"   Org ID (tenantid): {self.org_id}")

        return self.access_token

    def get_token(self):
        """Returns a valid access token, refreshing if expired."""
        if not self.access_token or time.time() > self.expires_at - 60:
            return self.fetch_token()
        return self.access_token

    def get_instance_url(self):
        """Return the Salesforce instance URL."""
        if not self.instance_url:
            self.fetch_token()
        return self.instance_url

    def get_org_id(self):
        """Return the Salesforce Org ID (tenantid)."""
        if not self.org_id:
            self.fetch_token()
        return self.org_id
