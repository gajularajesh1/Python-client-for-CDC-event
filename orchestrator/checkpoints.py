import json, os, base64

class ReplayStore:
    """Stores last replay id per channel so we can resume from last event."""
    def __init__(self, path="replay_state.json"):
        self.path = path
        self.data = self._load()

    def _load(self):
        if os.path.exists(self.path):
            with open(self.path, "r") as f:
                try:
                    return json.load(f)
                except Exception:
                    return {}
        return {}

    def get_replay_id(self, channel):
        """Get replay_id for channel, converting from base64 string to bytes."""
        replay_id_str = self.data.get(channel)
        if replay_id_str:
            try:
                return base64.b64decode(replay_id_str)
            except Exception:
                return None
        return None

    def save_replay_id(self, channel, replay_id):
        """Save replay_id for channel, converting bytes to base64 string."""
        # Convert bytes to base64 string for JSON serialization
        if isinstance(replay_id, bytes):
            replay_id_str = base64.b64encode(replay_id).decode('utf-8')
        else:
            replay_id_str = replay_id
        self.data[channel] = replay_id_str
        with open(self.path, "w") as f:
            json.dump(self.data, f)
