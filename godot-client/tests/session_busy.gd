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
	await client.initialize_and_connect()
	# The WebSocket may be open for one frame before the server closes it as busy.
	client._connection._is_connected = true
	_check(client.call_reducer("test").error == ERR_CONNECTION_ERROR, "no reducer on unaccepted socket")
	_check(client.call_procedure("test").error == ERR_CONNECTION_ERROR, "no procedure on unaccepted socket")
	client._connection._is_connected = false
	client._connection.session_busy.emit()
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
	await process_frame
	print("SESSION_BUSY_CHECK failures=", _failed)
	quit(0 if _failed == 0 else 1)

func _check(ok: bool, label: String) -> void:
	if not ok:
		_failed += 1
		push_error(label)
