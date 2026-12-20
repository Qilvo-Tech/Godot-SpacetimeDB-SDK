extends SceneTree

class Client extends SpacetimeDBClient:
	var opens := 0

	func _open_socket() -> void:
		opens += 1
		_begin_connection_generation()

	func _load_token_or_request() -> void:
		_open_socket()

var _disconnects := 0
var _failed := 0

func _initialize() -> void:
	_run.call_deferred()

func _run() -> void:
	var client := Client.new()
	client.schema_path = "res://tests/fixtures/vector3_schema"
	client.connection_options = SpacetimeDBConnectionOptions.new()
	client.debug_mode = false
	client.use_threading = false
	root.add_child(client)
	client.disconnected.connect(func() -> void: _disconnects += 1)
	var url := "http://localhost:3000"
	client.connection_options.threading = false
	client.connect_db(url, "db", client.connection_options)
	var db := client.get_local_database()
	var duplicate := SpacetimeDBConnectionOptions.new()
	duplicate.token = "ignored-duplicate"
	client.connect_db(url, "db", duplicate)
	await process_frame
	_check(client.opens == 1 and client.get_local_database() == db and client.get_token() == "",
		"same-frame duplicate cannot replace the database or credentials")
	_check_procedure_replies(client)
	# The WebSocket may be open for one frame before the server closes it as busy.
	client._connection._is_connected = true
	_check(not client.is_connected_db(), "open transport is not yet admitted")
	_check(client.call_reducer("test").error == ERR_CONNECTION_ERROR, "no reducer on unaccepted socket")
	_check(client.call_procedure("test").error == ERR_CONNECTION_ERROR, "no procedure on unaccepted socket")
	client._connection._is_connected = false
	client._connection.session_busy.emit()
	client.connect_db(url, "db", duplicate)
	await create_timer(0.35).timeout
	_check(client.opens == 2 and _disconnects == 0, "busy retries internally")
	client._busy_retries = client.MAX_BUSY_RETRIES
	client._connection.session_busy.emit()
	_check(_disconnects == 1, "exhaustion hands recovery back to the application")
	client._busy_retries = 0
	client._connection.session_busy.emit()
	client.disconnect_db(true)
	await create_timer(0.35).timeout
	_check(client.opens == 2, "logout cancels retry")
	client.connect_db("http://localhost:3000", "db", client.connection_options)
	client._session_id = "old-session"
	client._connection.session_busy.emit()
	client.connect_db("http://localhost:3000", "another-db", client.connection_options)
	await create_timer(0.35).timeout
	_check(client.opens == 4 and client._session_id.is_empty(), "database switch cancels retry and retires session")
	client.queue_free()
	var replacement := Client.new()
	replacement.schema_path = "res://tests/fixtures/vector3_schema"
	root.add_child(replacement)
	var options := SpacetimeDBConnectionOptions.new()
	options.threading = false
	replacement.connect_db(url, "first", options)
	db = replacement.get_local_database()
	replacement.disconnect_db(true)
	replacement.connect_db(url, "second", options)
	await process_frame
	_check(replacement.opens == 1 and replacement.get_local_database() == db,
		"retired initialization cannot open the replacement socket twice")
	replacement.queue_free()
	await process_frame
	print("SESSION_BUSY_CHECK failures=", _failed)
	quit(0 if _failed == 0 else 1)

func _check(ok: bool, label: String) -> void:
	if not ok:
		_failed += 1
		push_error(label)

func _check_procedure_replies(client: Client) -> void:
	var stream := StreamPeerBuffer.new()
	stream.put_u8(0)
	stream.put_u32(2)
	stream.put_u16(42)
	stream.put_64(0)
	stream.put_64(0)
	stream.put_u32(1)
	stream.seek(0)
	# Queued packets can finish decoding after the pending call was cleared.
	var reader := BSATNDeserializer.new(null, null)
	var reply := reader._read_procedure_result_message(stream)
	client._handle_parsed_message(reply)
	_check(reply != null and not reader.has_error(), "retired procedure response ignored")
	var call := SpacetimeDBProcedureCall.create(client, 1, &"U16")
	client._pending_procedure_call[1] = call
	client._handle_parsed_message(reply)
	_check(call.result != null and call.result.result_ok == 42 and client._pending_procedure_call.is_empty(),
		"active procedure response decoded with its pending return type")
