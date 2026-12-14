extends SceneTree

class Client extends SpacetimeDBClient:
	var saves := 0

	func _load_token_or_request() -> void:
		pass

	func _save_token(_value: String) -> void:
		saves += 1

class Transport extends SpacetimeDBConnection:
	var ids: Array[int] = []
	var status := OK

	func connect_to_database(_url: String, _db: String, _id: String, _confirmed: bool) -> void:
		_is_connected = true

	func send_bytes(packet: PackedByteArray) -> Error:
		ids.append(packet.decode_u32(1))
		return status

func _initialize() -> void:
	_run.call_deferred()

func _run() -> void:
	var client := Client.new()
	root.add_child(client)
	var opts := SpacetimeDBConnectionOptions.new()
	opts.save_token = false
	opts.threading = false
	opts.monitor_mode = false
	client.schema_path = "res://tests/fixtures/vector3_schema"
	client.connect_db("http://offline.invalid", "offline", opts)
	await process_frame
	client._connection.free()
	var transport := Transport.new(opts, "offline")
	client._connection = transport
	client.add_child(transport)
	transport.set_process(false)
	client._on_token_received("test")
	var ok := client.saves == 0
	opts.save_token = true
	client.save_token = false
	client._on_token_received("test")
	ok = ok and client.saves == 0
	client.save_token = true
	client._on_token_received("test")
	ok = ok and client.saves == 1
	client._session_ready = true
	var sub := client.subscribe(["SELECT * FROM example"])
	var sent := client.one_off_query("SELECT * FROM example")
	ok = ok and sent == OK and transport.ids.size() == 2 and transport.ids[0] != transport.ids[1]
	transport.status = ERR_CANT_CONNECT
	var failed := client.one_off_query("SELECT * FROM example")
	ok = ok and failed == ERR_CANT_CONNECT and client._pending_one_off_query_callbacks.size() == 1
	var rejection := SubscriptionErrorMessage.new()
	rejection.query_id = QueryIdData.new(sub.query_id)
	rejection.error_message = "offline test rejection"
	client._handle_parsed_message.call_deferred(rejection)
	var result := await sub.wait_for_applied(1.0)
	ok = ok and result == FAILED and sub.ended and sub.error_message == rejection.error_message
	transport._is_connected = false
	client.queue_free()
	await process_frame
	print("CLIENT_REQUEST_CHECK passed=", ok)
	quit(0 if ok else 1)
