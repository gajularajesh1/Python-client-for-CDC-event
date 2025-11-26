import grpc, io, time, json, base64, queue, threading
from fastavro import schemaless_reader, parse_schema
from pubsub.grpc_stubs.pubsub_api_pb2_grpc import PubSubStub
from pubsub.grpc_stubs.pubsub_api_pb2 import FetchRequest, SchemaRequest

PUBSUB_HOST = "api.pubsub.salesforce.com:7443"

class PubSubClient:
    def __init__(self, auth, schema_map, replay_store):
        self.auth = auth                # SalesforceAuth instance
        self.schema_map = schema_map    # {channel: avro_schema_dict} - optional fallback
        self.replay_store = replay_store
        self.schema_cache = {}  # Cache parsed schemas: {schema_id: parsed_schema}
        self.schema_dict_cache = {}  # Cache schema dicts: {schema_id: schema_dict} for field name mapping

    def _get_schema(self, stub, schema_id, metadata):
        """Fetch and cache Avro schema from Salesforce using schema_id."""
        if schema_id in self.schema_cache:
            return self.schema_cache[schema_id]
        
        # Fetch schema from Salesforce
        schema_request = SchemaRequest(schema_id=schema_id)
        schema_info = stub.GetSchema(schema_request, metadata=metadata)
        
        # Parse the schema JSON
        schema_dict = json.loads(schema_info.schema_json)
        parsed_schema = parse_schema(schema_dict)
        
        # Cache both parsed schema and dict
        self.schema_cache[schema_id] = parsed_schema
        self.schema_dict_cache[schema_id] = schema_dict
        return parsed_schema
    
    def _decode_changed_fields(self, changed_fields, schema_dict):
        """Convert hex field positions to actual field names."""
        if not changed_fields or not schema_dict:
            return changed_fields
        
        # Build a list of ALL field names in order (INCLUDING ChangeEventHeader)
        # This is important because hex values reference positions in the full schema
        def extract_all_fields_in_order(schema, prefix=""):
            """Extract all field names preserving exact order from schema."""
            fields_list = []
            
            if isinstance(schema, dict):
                if schema.get("type") == "record":
                    record_fields = schema.get("fields", [])
                    for field in record_fields:
                        field_name = field.get("name", "")
                        full_name = f"{prefix}.{field_name}" if prefix else field_name
                        fields_list.append(full_name)
                        
                        # Recursively process nested records (but don't add nested fields to position mapping)
                        # Only top-level fields matter for hex position mapping
                        field_type = field.get("type")
                        if isinstance(field_type, dict):
                            if field_type.get("type") == "record":
                                # For nested records, we don't add them to the position list
                                # as hex positions refer to top-level fields only
                                pass
                            elif field_type.get("type") == "array":
                                items = field_type.get("items", {})
                                if isinstance(items, dict) and items.get("type") == "record":
                                    pass  # Same for array items
            
            return fields_list
        
        # Extract ALL fields including ChangeEventHeader (for correct position mapping)
        all_fields_with_positions = extract_all_fields_in_order(schema_dict)
        
        # Try to decode hex values - Salesforce hex values represent field positions
        # The hex value is a bitmask where each bit represents a field position
        decoded_fields = []
        for field in changed_fields:
            if isinstance(field, str) and field.startswith("0x"):
                try:
                    # Convert hex to int
                    hex_value = int(field, 16)
                    
                    # Find all set bits - each bit represents a field position
                    set_bits = []
                    bit_pos = 0
                    temp = hex_value
                    while temp > 0:
                        if temp & 1:
                            set_bits.append(bit_pos)
                        bit_pos += 1
                        temp >>= 1
                    
                    # Map each set bit to a field name
                    # The bit position directly corresponds to the field position in the schema
                    # (including ChangeEventHeader at position 0)
                    for bit in set_bits:
                        if bit < len(all_fields_with_positions):
                            field_name = all_fields_with_positions[bit]
                            # Skip ChangeEventHeader itself - it's metadata, not a changed data field
                            if field_name != "ChangeEventHeader":
                                decoded_fields.append(field_name)
                        else:
                            # If bit position is out of range, keep original hex
                            decoded_fields.append(field)
                    
                    # If no bits were mapped, keep original hex
                    if not set_bits:
                        decoded_fields.append(field)
                except (ValueError, IndexError, TypeError):
                    # If decoding fails, keep the original hex value
                    decoded_fields.append(field)
            else:
                # Not a hex value, keep as-is (already decoded or not hex)
                decoded_fields.append(field)
        
        # Remove duplicates and return
        return list(dict.fromkeys(decoded_fields)) if decoded_fields else changed_fields

    def _decode_avro(self, avro_bytes, schema):
        """Convert Avro binary payload into Python dict."""
        bio = io.BytesIO(avro_bytes)
        return schemaless_reader(bio, schema)

    def subscribe(self, channel_name):
        """Subscribe to a CDC/Platform Event channel."""
        last_replay = self.replay_store.get_replay_id(channel_name)
        token = self.auth.get_token()
        instance_url = self.auth.get_instance_url()
        
        # Build metadata headers as required by Salesforce Pub/Sub API
        metadata = [
            ('accesstoken', token),
            ('instanceurl', instance_url),
            ("tenantid", self.auth.get_org_id()),
        ]
        
        creds = grpc.ssl_channel_credentials()

        with grpc.secure_channel(PUBSUB_HOST, creds) as chan:
            stub = PubSubStub(chan)
            
            # Use a queue to control request flow
            request_queue = queue.Queue()
            stop_requested = threading.Event()
            
            # Create a generator function for requests (bidirectional streaming)
            def request_generator():
                # First request: establish subscription
                replay_preset = 0  # LATEST
                if last_replay:
                    replay_preset = 2  # CUSTOM - use replay_id
                
                yield FetchRequest(
                    topic_name=channel_name,
                    replay_preset=replay_preset,
                    replay_id=last_replay if last_replay else b'',
                    num_requested=10  # Request 10 events initially
                )
                
                # Send additional requests only when needed (controlled by queue)
                while not stop_requested.is_set():
                    try:
                        # Wait for a request to be queued (with timeout to check stop flag)
                        request = request_queue.get(timeout=0.1)
                        yield request
                    except queue.Empty:
                        # Continue checking stop flag
                        continue
            
            # Stream responses and control flow
            try:
                for response in stub.Subscribe(request_generator(), metadata=metadata):
                    # Process events in the response
                    for event in response.events:
                        payload_bytes = event.event.payload
                        schema_id = event.event.schema_id
                        
                        # Get schema dynamically from Salesforce
                        schema = self._get_schema(stub, schema_id, metadata)
                        schema_dict = self.schema_dict_cache.get(schema_id, {})
                        
                        decoded = self._decode_avro(payload_bytes, schema)
                        
                        # Decode changedFields hex values to field names
                        if "ChangeEventHeader" in decoded and "changedFields" in decoded["ChangeEventHeader"]:
                            changed_fields = decoded["ChangeEventHeader"]["changedFields"]
                            decoded_fields = self._decode_changed_fields(changed_fields, schema_dict)
                            decoded["ChangeEventHeader"]["changedFields"] = decoded_fields

                        envelope = {
                            "source": "salesforce",
                            "channel": channel_name,
                            "replay_id": event.replay_id,
                            "ts_received": time.time(),
                            "payload": decoded
                        }
                        self.process_envelope(envelope)
                        # Convert bytes to base64 before saving
                        replay_id_bytes = event.replay_id if isinstance(event.replay_id, bytes) else event.replay_id
                        self.replay_store.save_replay_id(channel_name, replay_id_bytes)
                    
                    # Check pending events and request more if needed
                    # Request more events when pending_num_requested is low
                    pending = response.pending_num_requested
                    if pending < 5:  # Request more when pending drops below 5
                        try:
                            request_queue.put_nowait(FetchRequest(num_requested=10))
                        except queue.Full:
                            pass  # Queue is full, skip
            finally:
                stop_requested.set()  # Signal generator to stop

    def process_envelope(self, envelope):
        """Handle each decoded event (print or forward)."""
        print(json.dumps(envelope["payload"], indent=2))
