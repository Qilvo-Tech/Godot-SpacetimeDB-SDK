extends SceneTree

class Client extends SpacetimeDBClient:
	var opens := 0

	func _open_socket() -> void:
		opens += 1
		_begin_connection_generation()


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
	var settings := client.connection_options
	_check(settings.session_busy_max_retries == 8 and settings.session_busy_retry_delay == 0.25, "retry defaults")
	settings.token = "test"
	settings.threading = false
	settings.save_token = false
	settings.session_busy_max_retries = 1
	settings.session_busy_retry_delay = 0.05
	client.connect_db(url, "db")
	var db := client.get_local_database()
	var duplicate := SpacetimeDBConnectionOptions.new()
	duplicate.token = "ignored-duplicate"
	client.connect_db(url, "db", duplicate)
	await process_frame
	_check(client.opens == 1 and client.get_local_database() == db and client.get_token() == "test",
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
	await create_timer(0.15).timeout
	_check(client.opens == 2 and _disconnects == 0, "busy retries internally")
	client._connection.session_busy.emit()
	_check(_disconnects == 1, "exhaustion hands recovery back to the application")
	client.reconnect_db()
	client._connection.session_busy.emit()
	client.disconnect_db(true)
	await create_timer(0.15).timeout
	_check(client.opens == 3 and client._session_id.is_empty(), "logout cancels retry")
	client.connect_db("http://localhost:3000", "db", client.connection_options)
	var session := client._session_id
	client._connection.session_busy.emit()
	client.connect_db("http://localhost:3000", "another-db", client.connection_options)
	await create_timer(0.15).timeout
	_check(client.opens == 5 and client._session_id != session, "database switch cancels retry and retires session")
	settings.session_busy_max_retries = 0
	client.disconnect_db()
	client.connect_db(url, "db", settings)
	client._connection.session_busy.emit()
	_check(_disconnects == 2 and not client._connecting, "zero disables busy retries")
	session = client._session_id
	settings.token = "replacement"
	client.connect_db(url, "db", settings)
	_check(client._session_id != session, "replacement credentials start a new session")
	client.queue_free()
	await _check_proxy_recovery(url)
	var replacement := Client.new()
	replacement.schema_path = "res://tests/fixtures/vector3_schema"
	root.add_child(replacement)
	var options := SpacetimeDBConnectionOptions.new()
	options.threading = false
	options.token = "test"
	options.save_token = false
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

func _check_proxy_recovery(url: String) -> void:
	var client := Client.new()
	client.schema_path = "res://tests/fixtures/vector3_schema"
	root.add_child(client)
	var options := SpacetimeDBConnectionOptions.new()
	options.session_host = "region"
	options.token = "first"
	options.save_token = false
	client.connect_db(url, "db", options)
	await process_frame
	var session := client._session_id
	var admission := IdentityTokenMessage.new()
	admission.identity = PackedByteArray([1])
	client._handle_parsed_message(admission)
	options.token = "renewed"
	client.connect_db("http://localhost:3001", "db", options)
	_check(client._session_id == session and client.get_token() == "renewed", "proxy renewal preserves session")
	admission.identity = PackedByteArray([2])
	client._handle_parsed_message(admission)
	_check(client._session_id.is_empty() and not client._session_ready, "changed identity rejected")
	client.queue_free()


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
	for return_type in [&"U8", &"U32", &"Unknown", &"U16"]:
		var pending := SpacetimeDBProcedureCall.create(client, 1, return_type)
		client._pending_procedure_call[1] = pending
		stream.seek(0)
		client._handle_parsed_message(reader._read_procedure_result_message(stream))
		var result := pending.result
		_check(result != null and not reader.has_error() and client._pending_procedure_call.is_empty(),
			"procedure reply resolved once")
		if return_type == &"U16":
			_check(result.result_ok == 42 and result.result_err == null, "valid reply after invalid replies")
		else:
			_check(result.result_ok == null and result.result_err != null, "invalid reply only reports error")
