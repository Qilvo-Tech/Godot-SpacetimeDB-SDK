#@tool
class_name SpacetimeDBClient extends Node

# --- Configuration ---
@export var base_url: String = "http://127.0.0.1:3000"
@export var database_name: String = "quickstart-chat" # Example
@export var schema_path: String = "res://spacetime_bindings/schema"
@export var auto_connect: bool = false
@export var auto_request_token: bool = true
@export var token_save_path: String = "user://spacetimedb_token.dat" # Use a more specific name
@export var one_time_token: bool = false
@export var save_token: bool = true
@export var compression: SpacetimeDBConnection.CompressionPreference
@export var debug_mode: bool = true
@export var current_subscriptions: Dictionary[int, SpacetimeDBSubscription]
@export var use_threading: bool = true
## Maximum decoded bytes in one WebSocket packet, including coalesced v3 messages.
@export var max_decompressed_packet_bytes: int = 8 * 1024 * 1024

class ReceivedPacket extends RefCounted:
	var generation: int
	var bytes: PackedByteArray

class ParsedDelivery extends RefCounted:
	var generation: int
	var message: Resource

var _connection_generation: int = 0
var _accepting_packets: bool = false
var _session_ready: bool = false
var _connecting := false

var deserializer_worker: Thread
var _packet_queue: Array[ReceivedPacket] = []
var _packet_semaphore: Semaphore
var _result_queue: Array[ParsedDelivery] = []
var _result_mutex: Mutex
var _packet_mutex: Mutex
var _thread_should_exit: bool = false

@export var connection_options: SpacetimeDBConnectionOptions


# --- Components ---
var _connection: SpacetimeDBConnection
var _deserializer: BSATNDeserializer
var _serializer: BSATNSerializer
var _local_db: LocalDatabase
var _rest_api: SpacetimeDBRestAPI # Optional, for token/REST calls

# --- State ---
# Per logical client, never shared through options or persisted with credentials.
var _session_id: String = ""
var _session_host := ""
var _busy_retries_left := 0
var _connection_id: PackedByteArray
var _identity: PackedByteArray
var _token: String
var _is_initialized := false
var _received_initial_subscription := false
var _next_query_id := 0
var _next_request_id := 0
var _pending_reducer_call: Dictionary[int, SpacetimeDBReducerCall] = {}
var _pending_procedure_call: Dictionary[int, SpacetimeDBProcedureCall] = {}
var _pending_subscriptions: Dictionary[int, SpacetimeDBSubscription]
var _pending_one_off_query_callbacks: Dictionary[int,SpacetimeDBPendingOneOffQuery]

# Anon-token POST to /v1/identity flakily returns RESULT_CONNECTION_ERROR on web;
# retry with backoff before surfacing the fatal connection_error.
const _TOKEN_REQUEST_MAX_ATTEMPTS: int = 4
const _TOKEN_REQUEST_BASE_DELAY_S: float = 0.5
var _token_request_attempts: int = 0

# --- Signals ---
signal connected(identity: PackedByteArray, token: String)
signal disconnected
signal connection_error(code: int, reason: String)
signal database_initialized
signal database_update(table_update: TableUpdateData) # Emitted for each table update

# From LocalDatabase
signal row_inserted(table_name: String, row: Resource)
signal row_updated(table_name: String, old_row: Resource, new_row: Resource)
signal row_deleted(table_name: String, row: Resource)
signal row_transactions_completed(table_name: String)
signal cache_batch_applied(batch: SpacetimeDBCacheBatch)
signal cache_batch_completed(batch: SpacetimeDBCacheBatch)

signal reducer_call_sent(request_id: int)
signal reducer_call_response(response: ReducerResultMessage)
signal reducer_call_timeout(request_id: int) # TODO: Implement timeout logic
signal procedure_call_response(response: ProcedureResultMessage)
signal transaction_update_received(update: TransactionUpdateMessage)

func _ready():
	if auto_connect:
		initialize_and_connect()

func _exit_tree():
	if deserializer_worker:
		_thread_should_exit = true
		_packet_semaphore.post()
		deserializer_worker.wait_to_finish()
		deserializer_worker = null

# virtual func _init_db()
func _init_db(local_db: LocalDatabase) -> void:
	pass

func print_log(log_message: String):
	if debug_mode:
		print(log_message)

func initialize_and_connect():
	if _is_initialized:
		printerr("SpacetimeDBClient: already Initialized. something went wrong.")
		return

	if not connection_options:
		connection_options = SpacetimeDBConnectionOptions.new()
	if _session_host.is_empty():
		_session_host = base_url
	print_log("SpacetimeDBClient: Initializing...")
	# 1. Load Schema
	var module_name: String = get_meta("module_name", "")
	var schema := SpacetimeDBSchema.new(module_name, schema_path, debug_mode)
	# 2. Initialize Parser
	_deserializer = BSATNDeserializer.new(schema, self, debug_mode)
	_serializer = BSATNSerializer.new(schema,debug_mode)

	# 3. Initialize Local Database
	_local_db = LocalDatabase.new(schema, self)
	_init_db(_local_db)

	# Connect to LocalDatabase signals to re-emit them
	_local_db.row_inserted.connect(func(tn, r) -> void: row_inserted.emit(tn, r))
	_local_db.row_updated.connect(func(tn, p, r) -> void: row_updated.emit(tn, p, r))
	_local_db.row_deleted.connect(func(tn, r) -> void: row_deleted.emit(tn, r))
	_local_db.row_transactions_completed.connect(func(tn) -> void: row_transactions_completed.emit(tn))
	_local_db.cache_batch_applied.connect(func(batch: SpacetimeDBCacheBatch) -> void: cache_batch_applied.emit(batch))
	_local_db.cache_batch_completed.connect(func(batch: SpacetimeDBCacheBatch) -> void: cache_batch_completed.emit(batch))
	_local_db.name = "LocalDatabase"
	add_child(_local_db) # Add as child if it needs signals

	# 4. Initialize REST API Handler (optional, mainly for token)
	_create_rest_api()

	# 5. Initialize Connection Handler
	_create_connection()

	# A second connect in the same frame must reuse the database and listeners.
	_is_initialized = true
	_connecting = true
	var generation := _connection_generation
	await get_tree().process_frame
	print_log("SpacetimeDBClient: Initialization complete.")
	self.database_initialized.emit()

	# A caller can cancel while we wait for the frame or inside database_initialized.
	if generation == _connection_generation and is_inside_tree():
		_load_token_or_request()


func _create_rest_api() -> void:
	_rest_api = SpacetimeDBRestAPI.new(base_url, debug_mode)
	_rest_api.token_received.connect(_on_token_received)
	_rest_api.token_request_failed.connect(_on_token_request_failed)
	_rest_api.name = "RestAPI"
	add_child(_rest_api)


func _create_connection() -> void:
	_connection = SpacetimeDBConnection.new(connection_options, database_name)
	_connection.disconnected.connect(_on_transport_disconnected)
	_connection.session_busy.connect(_on_session_busy)
	_connection.connection_error.connect(_on_transport_error)
	_connection.message_received.connect(_on_websocket_message_received)
	_connection.name = "Connection"
	add_child(_connection)



func _load_token_or_request():
	if not _token.is_empty():
		# If token is already set, use it
		_on_token_received(_token)
		return

	if one_time_token == false:
		# Try loading saved token
		if FileAccess.file_exists(token_save_path):
			var file := FileAccess.open(token_save_path, FileAccess.READ)
			if file:
				var saved_token := file.get_as_text().strip_edges()
				file.close()
				if not saved_token.is_empty():
					print_log("SpacetimeDBClient: Using saved token.")
					_on_token_received(saved_token) # Directly use the saved token
					return

	# If no valid saved token, request a new one if auto-request is enabled
	if auto_request_token:
		print_log("SpacetimeDBClient: No valid saved token found, requesting new one.")
		_rest_api.request_new_token()
	else:
		printerr("SpacetimeDBClient: No token available and auto_request_token is false.")
		_on_transport_error(-1, "Authentication token unavailable")

func _open_socket() -> void:
	if use_threading == true and not OS.has_feature("threads"):
		push_error("Threads not supported by this build (non-threaded export). Threading has been disabled.")
		use_threading = false

	# Reuse the existing worker on reconnect (connect_db re-called) — a second
	# thread would race the same packet queue.
	if use_threading and deserializer_worker == null:
		_packet_mutex = Mutex.new()
		_packet_semaphore = Semaphore.new()
		_result_mutex = Mutex.new()
		deserializer_worker = Thread.new()
		deserializer_worker.start(_thread_loop)

	var connection_id := Crypto.new().generate_random_bytes(16).hex_encode()
	_begin_connection_generation()
	_connection.connect_to_database(base_url, database_name, connection_id, connection_options.confirmed_reads, _session_id)


func _on_session_busy() -> void:
	# The host is retiring the previous socket. Give its disconnect reducer
	# time to finish without starting a second application recovery loop.
	if not _connecting or _busy_retries_left <= 0:
		_on_transport_disconnected()
		return
	_invalidate_delivery()
	var generation := _connection_generation
	_busy_retries_left -= 1
	var delay := connection_options.session_busy_retry_delay
	await get_tree().create_timer(delay, true, false, true).timeout
	if generation == _connection_generation and is_inside_tree() and _connection != null:
		_open_socket()


func _on_token_received(received_token: String):
	print_log("SpacetimeDBClient: Token acquired.")
	_token_request_attempts = 0
	self._token = received_token
	if save_token and connection_options.save_token:
		_save_token(received_token)
	if _session_id.is_empty():
		_identity = PackedByteArray()
		_session_id = Crypto.new().generate_random_bytes(16).hex_encode()
	_busy_retries_left = connection_options.session_busy_max_retries
	# Pass token to components that need it
	_connection.set_token(self._token)
	_rest_api.set_token(self._token) # REST API might also need it

	_open_socket()

func _on_token_request_failed(error_code: int, _response_body: String) -> void:
	var rest_api: SpacetimeDBRestAPI = _rest_api
	_token_request_attempts += 1
	if _token_request_attempts < _TOKEN_REQUEST_MAX_ATTEMPTS:
		var delay: float = _TOKEN_REQUEST_BASE_DELAY_S * pow(2.0, float(_token_request_attempts - 1))
		printerr("SpacetimeDBClient: token acquire failed (code %d), retrying in %.1fs (attempt %d/%d)"
			% [error_code, delay, _token_request_attempts, _TOKEN_REQUEST_MAX_ATTEMPTS])
		# The client (or its _rest_api) can be freed during the wait (teardown) —
		# guard get_tree() before the await and _rest_api after.
		var tree := get_tree()
		if tree == null:
			return
		await tree.create_timer(delay).timeout
		if not is_instance_valid(_rest_api) or _rest_api != rest_api:
			return
		_rest_api.request_new_token()
		return
	printerr("SpacetimeDBClient: Failed to acquire token after %d attempts. Cannot connect." % _token_request_attempts)
	_token_request_attempts = 0
	_on_transport_error(error_code, "Failed to acquire authentication token")

func _save_token(token_to_save: String):
	var file := FileAccess.open(token_save_path, FileAccess.WRITE)
	if file:
		file.store_string(token_to_save)
		file.close()
	else:
		printerr("SpacetimeDBClient: Failed to save token to path: ", token_save_path)

# --- WebSocket Message Handling ---
func _process(_delta: float) -> void:
	# The worker delivers the initial identity before the session is ready.
	if use_threading and _accepting_packets:
		_process_results_asynchronously()

func _invalidate_delivery() -> void:
	_connection_generation += 1
	_accepting_packets = false
	_session_ready = false

func _begin_connection_generation() -> void:
	_invalidate_delivery()
	_accepting_packets = true

func _on_transport_disconnected() -> void:
	_connecting = false
	_invalidate_delivery()
	disconnected.emit()

func _on_transport_error(code: int, reason: String) -> void:
	_connecting = false
	_invalidate_delivery()
	connection_error.emit(code, reason)

func _reset_connection_cache() -> void:
	for subscription: SpacetimeDBSubscription in current_subscriptions.values():
		subscription._active = false
		subscription._ended = true
		subscription.queue_free()
	for subscription: SpacetimeDBSubscription in _pending_subscriptions.values():
		subscription._active = false
		subscription._ended = true
		subscription.queue_free()
	current_subscriptions.clear()
	_pending_subscriptions.clear()
	_pending_one_off_query_callbacks.clear()
	# A call can have committed even if the response was lost. Never replay it.
	_pending_reducer_call.clear()
	_pending_procedure_call.clear()
	_local_db.retire_all_query_sets()
	_local_db.retire_saved_rows()

func _handle_delivery(message: Resource, generation: int) -> void:
	if generation != _connection_generation or not _accepting_packets:
		return
	if not _session_ready and not message is IdentityTokenMessage:
		return
	_handle_parsed_message(message)

func _on_websocket_message_received(raw_bytes: PackedByteArray) -> void:
	if not _is_initialized or not _accepting_packets:
		return
	var generation: int = _connection_generation
	if use_threading:
		var packet: ReceivedPacket = ReceivedPacket.new()
		packet.generation = generation
		packet.bytes = raw_bytes
		_packet_mutex.lock()
		_packet_queue.append(packet)
		_packet_mutex.unlock()
		_packet_semaphore.post()
	else:
		var messages: Array[Resource] = _parse_packet_and_get_resource(_decompress_and_parse(raw_bytes, generation), generation)
		for message: Resource in messages:
			_handle_delivery(message, generation)

func _thread_loop() -> void:
	while not _thread_should_exit:
		_packet_semaphore.wait()
		if _thread_should_exit: break

		_packet_mutex.lock()

		if _packet_queue.is_empty():
			_packet_mutex.unlock()
			continue
		if _packet_queue.size() >1:
			print_log("BSATN-Thread: package_queue: " + str(_packet_queue.size()))
		var packet_to_process: ReceivedPacket = _packet_queue.pop_front()
		_packet_mutex.unlock()

		var message_resources: Array[Resource]
		var payload := _decompress_and_parse(packet_to_process.bytes, packet_to_process.generation)
		message_resources = _parse_packet_and_get_resource(payload, packet_to_process.generation)

		if message_resources.size() >= 1:
			_result_mutex.lock()
			for message: Resource in message_resources:
				var delivery: ParsedDelivery = ParsedDelivery.new()
				delivery.generation = packet_to_process.generation
				delivery.message = message
				_result_queue.append(delivery)
			_result_mutex.unlock()


func _process_results_asynchronously() -> void:
	if use_threading and not _result_mutex:
		printerr("SpacetimeDBClient: Threading setup corrupted: _result_mutex missing")
		return

	if use_threading: _result_mutex.lock()

	if _result_queue.is_empty():
		if use_threading: _result_mutex.unlock()
		return
	# New worker results must queue separately while callbacks run.
	var result_batch: Array[ParsedDelivery] = _result_queue
	_result_queue = []
	if use_threading: _result_mutex.unlock()

	var messages_remaining: int = result_batch.size()
	for delivery: ParsedDelivery in result_batch:
		_handle_delivery(delivery.message, delivery.generation)
		messages_remaining -= 1
		if debug_mode and messages_remaining > 0:
			print_log("BSATN-Thread: result_queue: " + str(messages_remaining))



func _decompress_and_parse(raw_bytes: PackedByteArray, generation: int = -1) -> PackedByteArray:
	if max_decompressed_packet_bytes <= 0:
		return _reject_packet("Decoded packet size limit must be positive", generation)
	if raw_bytes.size() < 2:
		return _reject_packet("Empty server packet or payload", generation)

	var compression_tag: int = raw_bytes[0]
	var payload: PackedByteArray = raw_bytes.slice(1)
	var compression_mode: FileAccess.CompressionMode
	match compression_tag:
		SpacetimeDBConnection.CompressionPreference.NONE:
			if payload.size() > max_decompressed_packet_bytes:
				return _reject_packet("Server packet exceeds decoded size limit", generation)
			return payload
		SpacetimeDBConnection.CompressionPreference.BROTLI:
			compression_mode = FileAccess.COMPRESSION_BROTLI
		SpacetimeDBConnection.CompressionPreference.GZIP:
			compression_mode = FileAccess.COMPRESSION_GZIP
		_:
			return _reject_packet("Unknown server packet compression tag: %d" % compression_tag, generation)

	var decoded: PackedByteArray
	if compression_mode == FileAccess.COMPRESSION_BROTLI:
		# Godot 4.7.2's dynamic Brotli decoder hangs on truncated input; fixed decoding rejects it.
		decoded = payload.decompress(max_decompressed_packet_bytes, compression_mode)
	else:
		decoded = payload.decompress_dynamic(max_decompressed_packet_bytes, compression_mode)
	if decoded.is_empty():
		return _reject_packet("Server packet decompression failed, is empty, or exceeds decoded size limit", generation)
	return decoded

func _reject_packet(reason: String, generation: int = -1) -> PackedByteArray:
	if use_threading:
		_on_packet_decode_failed.call_deferred(reason, generation)
	else:
		_on_packet_decode_failed(reason, generation)
	return PackedByteArray()

func _on_packet_decode_failed(reason: String, generation: int = -1) -> void:
	if generation >= 0 and (generation != _connection_generation or not _accepting_packets):
		return
	_invalidate_delivery()
	printerr("SpacetimeDBClient: ", reason)
	if _connection != null and _connection.is_connected_db():
		_connection.disconnect_from_server(1002, "Invalid server packet")
	connection_error.emit(ERR_PARSE_ERROR, reason)

func _parse_packet_and_get_resource(bsatn_bytes: PackedByteArray, generation: int) -> Array[Resource]:
	if not _deserializer or bsatn_bytes.is_empty(): return []

	var result: Array[Resource] = []
	var failure: String = ""
	var stream: StreamPeerBuffer = StreamPeerBuffer.new()
	stream.data_array = bsatn_bytes
	while stream.get_position() < stream.get_size():
		var message_start: int = stream.get_position()
		var message: Resource = _deserializer._parse_message_from_stream(stream)
		if _deserializer.has_error():
			failure = _deserializer.get_last_error()
			break
		if message == null:
			failure = "Parser returned a null message"
			break
		if stream.get_position() == message_start:
			failure = "Parser consumed 0 bytes"
			break
		result.append(message)

	if not failure.is_empty():
		var reason: String = "Failed to parse BSATN packet: " + failure
		_reject_packet(reason, generation)
		return []
	return result

func _handle_parsed_message(message_resource: Resource):
	if message_resource == null:
		printerr("SpacetimeDBClient: Parser returned null message resource.")
		return

	# Handle known message types

	if message_resource is IdentityTokenMessage:
		var identity_token: IdentityTokenMessage = message_resource
		if _session_ready:
			_on_packet_decode_failed("Duplicate initial connection message")
			return
		if not _identity.is_empty() and _identity != identity_token.identity:
			_session_id = ""
			_on_packet_decode_failed("Reconnect returned a different identity")
			return
		var generation: int = _connection_generation
		_reset_connection_cache()
		if generation != _connection_generation:
			return
		_connecting = false
		_session_ready = true
		print_log("SpacetimeDBClient: Received Identity Token Message.")
		_identity = identity_token.identity
		if not _token and identity_token.token:
			_token = identity_token.token
		_connection_id = identity_token.connection_id
		self.connected.emit(_identity, _token)

	elif message_resource is SubscribeAppliedMessage:
		var message: SubscribeAppliedMessage = message_resource
		var subscription: SpacetimeDBSubscription = _pending_subscriptions.get(message.query_id.id)
		if subscription == null:
			return
		if not _local_db.apply_database_subscription_applied(message):
			_on_packet_decode_failed(_local_db.get_last_apply_error())
			return
		_pending_subscriptions.erase(subscription.query_id)
		current_subscriptions[subscription.query_id] = subscription
		subscription.applied.emit()
		return

	elif message_resource is UnsubscribeAppliedMessage:
		var message: UnsubscribeAppliedMessage = message_resource
		var subscription: SpacetimeDBSubscription = current_subscriptions.get(message.query_id.id)
		if subscription == null:
			return
		if not _local_db.apply_database_unsubscription_applied(message):
			_on_packet_decode_failed(_local_db.get_last_apply_error())
			return
		current_subscriptions.erase(subscription.query_id)
		subscription._ended = true
		subscription.end.emit()
		subscription.queue_free()
		return

	elif message_resource is SubscriptionErrorMessage:
		var message: SubscriptionErrorMessage = message_resource
		if message.query_id != null:
			var subscription: SpacetimeDBSubscription = current_subscriptions.get(message.query_id.id)
			if subscription != null:
				if not _local_db.retire_query_set(subscription.query_id):
					_on_packet_decode_failed(_local_db.get_last_apply_error())
					return
			else:
				subscription = _pending_subscriptions.get(message.query_id.id)
			current_subscriptions.erase(message.query_id.id)
			_pending_subscriptions.erase(message.query_id.id)
			if subscription != null:
				subscription._ended = true
				subscription.end.emit()
				subscription.queue_free()
		printerr("SpacetimeDBClient: Received SubscriptionErrorMessage: %s" % message.error_message)
		return

	elif message_resource is TransactionUpdateMessage:
		_handle_transaction_update(message_resource)
		return

	elif message_resource is OneOffQueryResponseMessage:
		var message : OneOffQueryResponseMessage = message_resource
		var pending_query: SpacetimeDBPendingOneOffQuery = _pending_one_off_query_callbacks.get(message.request_id,SpacetimeDBPendingOneOffQuery.new())
		var result_generation: int = _connection_generation
		var callback: Callable
		callback = pending_query.callback
		_pending_one_off_query_callbacks.erase(message.request_id)
		if callback.is_valid():
			callback.call(message)
		else:
			printerr("Callback for one off query request %s is invalid" % message.request_id)
		if pending_query.save && message.result_ok.size():
			if result_generation != _connection_generation or not _can_save_one_off():
				printerr("SpacetimeDBClient: One-off result delivered; cache save rejected because subscription/session ownership changed.")
				return
			var tx_update : TransactionUpdateMessage = TransactionUpdateMessage.new()
			var db_update := DatabaseUpdateData.new()
			db_update.tables = message.result_ok
			tx_update.query_sets.append(db_update)
			_handle_transaction_update(tx_update)
		print_log("SpacetimeDBClient: Received message resource type: OneOffQueryResponseMessage")
		return

	elif message_resource is ReducerResultMessage:
		#print_log("SpacetimeDBClient: Handle Reducer result message")
		match message_resource.reducer_result.value:
			ReducerOutcomeEnum.Options.ok:
				var ok_payload: ReducerResultOk = message_resource.reducer_result.get_ok()
				if ok_payload:
					_handle_transaction_update(ok_payload.tx_update)
				print_log("SpacetimeDBClient: Reducer returned sucessfully with data: %s" % str(message_resource.reducer_result.get_ok()))
			ReducerOutcomeEnum.Options.okEmpty:
				print_log("SpacetimeDBClient: Reducer returned sucessfully without data")
			ReducerOutcomeEnum.Options.err:
				if debug_mode:
					printerr("SpacetimeDBClient: Reducer returned with error: ", message_resource.reducer_result.get_err())
			ReducerOutcomeEnum.Options.internalError:
				if debug_mode:
					printerr("SpacetimeDBClient: Reducer returned with server internal error: ", message_resource.reducer_result.get_internal_error())
		if _pending_reducer_call.has(message_resource.request_id):
			var reducer_call := _pending_reducer_call[message_resource.request_id]
			_pending_reducer_call.erase(message_resource.request_id)
			reducer_call.on_response(message_resource)
			reducer_call_response.emit(message_resource)
		else:
			printerr("SpacetimeDBClient: Reducer timed out before the response message arrived")
		return
	elif message_resource is ProcedureResultMessage:
		var message: ProcedureResultMessage = message_resource
		var procedure_call := _pending_procedure_call.get(message.request_id) as SpacetimeDBProcedureCall
		if procedure_call == null:
			return
		_pending_procedure_call.erase(message.request_id)
		_deserializer.decode_procedure_result(message, procedure_call.return_type_bsatn)
		procedure_call.on_response(message)
		procedure_call_response.emit(message)
	else:
		print_log("SpacetimeDBClient: Received unhandled message resource type: " + message_resource.get_class())

func _make_committed_status() -> UpdateStatusData:
	var s := UpdateStatusData.new()
	s.status_type = UpdateStatusData.StatusType.COMMITTED
	return s

func _make_failed_status(failure_message: String) -> UpdateStatusData:
	var s := UpdateStatusData.new()
	s.status_type = UpdateStatusData.StatusType.FAILED
	s.failure_message = failure_message
	return s

func _handle_transaction_update(update_sets : TransactionUpdateMessage):
	if not _local_db.apply_transaction_update(update_sets):
		_on_packet_decode_failed(_local_db.get_last_apply_error())
		return
	# Emit the full transaction update signal regardless of status
	self.transaction_update_received.emit(update_sets)


# --- Public API ---

func connect_db(host_url: String, database_name: String, options: SpacetimeDBConnectionOptions = null):
	host_url = host_url.trim_suffix("/")
	database_name = database_name.to_lower()
	var host_changed := _is_initialized and self.base_url != host_url
	if not options and not host_changed:
		options = connection_options
	if not options:
		options = SpacetimeDBConnectionOptions.new()
	var session_host := options.session_host if not options.session_host.is_empty() else host_url
	if _is_initialized:
		var session_changed := _session_host != session_host or self.database_name != database_name
		if host_changed or session_changed:
			if session_changed:
				_session_id = ""
			if host_changed:
				_token = ""
			# A disconnected callback must not reopen the previous endpoint.
			_connecting = true
			_disconnect_transport(true)
			if not _connecting:
				return
		elif _connection_active():
			return
		# Trusted proxies renew credentials on each connection. Admission still checks identity.
		if options.session_host.is_empty() and not options.token.is_empty() and options.token != _token:
			_session_id = ""
	connection_options = options
	_session_host = session_host
	self.base_url = host_url
	self.database_name = database_name
	self.compression = options.compression
	self.one_time_token = options.one_time_token or host_changed
	if not options.token.is_empty():
		self._token = options.token
	self.debug_mode = options.debug_mode
	self.use_threading = options.threading

	if not _is_initialized:
		initialize_and_connect()
	else:
		if _rest_api == null:
			_create_rest_api()
		if _connection == null:
			_create_connection()
		_connecting = true
		_load_token_or_request()

func reconnect_db(clear_db: bool = false):
	if not _is_initialized:
		printerr("SpacetimeDBClient: not initialized. connect with connect_db() first")
		return
	if _connection_active():
		return
	if clear_db:
		_reset_connection_cache()
		_local_db.clear_local_db()
	connect_db(base_url, database_name, connection_options)

func disconnect_db(clear_db: bool = false):
	_connecting = false
	_session_id = ""
	_disconnect_transport(clear_db)


func _connection_active() -> bool:
	# A socket closing after a parser error still owns the transport until CLOSED.
	return _connecting or (_connection != null and _connection.is_active())


func _disconnect_transport(clear_db: bool) -> void:
	_invalidate_delivery()
	if clear_db and _local_db != null:
		_reset_connection_cache()
		_local_db.clear_local_db()
	var was_active: bool = false
	if _connection != null:
		was_active = _connection.is_active()
		_connection.disconnected.disconnect(_on_transport_disconnected)
		_connection.session_busy.disconnect(_on_session_busy)
		_connection.connection_error.disconnect(_on_transport_error)
		_connection.message_received.disconnect(_on_websocket_message_received)
		_connection.disconnect_from_server()
		_connection.queue_free()
		_connection = null
	if _rest_api != null:
		_rest_api.token_received.disconnect(_on_token_received)
		_rest_api.token_request_failed.disconnect(_on_token_request_failed)
		_rest_api.queue_free()
		_rest_api = null
	_token_request_attempts = 0
	if was_active:
		disconnected.emit()

func is_connected_db() -> bool:
	return _session_ready and _connection != null and _connection.is_connected_db()

## The untyped local database instance, use the generated .Db property for querying
func get_local_database() -> LocalDatabase:
	return _local_db

func get_local_identity() -> PackedByteArray:
	return _identity

func get_token() -> StringName:
	return _token

func subscribe(queries: PackedStringArray) -> SpacetimeDBSubscription:
	if not is_connected_db():
		printerr("SpacetimeDBClient: Cannot subscribe, not connected.")
		return SpacetimeDBSubscription.fail(ERR_CONNECTION_ERROR)

	# 1. Generate a request ID
	var request_id := _next_request_id
	_next_request_id += 1
	var query_id := _next_query_id
	_next_query_id += 1
	# 2. Create the correct payload Resource
	var payload_data := SubscribeMessage.new(_next_request_id, query_id, queries)

	# 3. Serialize the complete ClientMessage using the universal function
	var message_bytes := _serializer.serialize_client_message(
		SpacetimeDBClientMessage.SUBSCRIBE,
		payload_data
	)

	if _serializer.has_error():
		printerr("SpacetimeDBClient: Failed to serialize Subscribe message: %s" % _serializer.get_last_error())
		return SpacetimeDBSubscription.fail(ERR_PARSE_ERROR)

	# 4. Create subscription handle
	var subscription := SpacetimeDBSubscription.create(self, query_id, queries)

	# 5. Send the binary message via WebSocket
	if _connection and _connection._websocket:
		var err := _connection.send_bytes(message_bytes)
		if err != OK:
			printerr("SpacetimeDBClient: Error sending Subscribe BSATN message: %s" % error_string(err))
			subscription.error = err
			subscription._ended = true
		else:
			print_log("SpacetimeDBClient: Subscribe request sent successfully (BSATN), Query ID: %d" % query_id)
			_pending_subscriptions.set(query_id, subscription)
			# Add as child for signals
			subscription.name = "Subscription"
			add_child(subscription)
			_local_db.retire_saved_rows()

		return subscription

	printerr("SpacetimeDBClient: Internal error - WebSocket peer not available in connection.")
	subscription.error = ERR_CONNECTION_ERROR
	subscription._ended = true
	return subscription

func unsubscribe(query_id: int, send_deletes: UnsubscribeMessage.UnsubscribeFlags = UnsubscribeMessage.UnsubscribeFlags.Default) -> Error:
	if not is_connected_db():
		printerr("SpacetimeDBClient: Cannot unsubscribe, not connected.")
		return ERR_CONNECTION_ERROR

	var request_id:= _next_request_id
	_next_request_id += 1
	# 1. Create the correct payload Resource
	var payload_data := UnsubscribeMessage.new(request_id, query_id)
	payload_data.flags = send_deletes
	# 2. Serialize the complete ClientMessage using the universal function
	var message_bytes := _serializer.serialize_client_message(
		SpacetimeDBClientMessage.UNSUBSCRIBE,
		payload_data
	)

	if _serializer.has_error():
		printerr("SpacetimeDBClient: Failed to serialize Unsubscribe message: %s" % _serializer.get_last_error())
		return ERR_PARSE_ERROR

	# 3. Send the binary message via WebSocket
	if _connection and _connection._websocket:
		var err := _connection.send_bytes(message_bytes)
		if err != OK:
			printerr("SpacetimeDBClient: Error sending Unsubscribe BSATN message: %s" % error_string(err))
			return err

		print_log("SpacetimeDBClient: Unsubscribe request sent successfully (BSATN), Query ID: %d" % query_id)
		return OK

	printerr("SpacetimeDBClient: Internal error - WebSocket peer not available in connection.")
	return ERR_CONNECTION_ERROR

func _can_save_one_off() -> bool:
	return _session_ready and _pending_subscriptions.is_empty() and current_subscriptions.is_empty() and not _local_db.has_active_query_sets()

## Results always reach the callback; saved cache rows require no managed subscriptions.
func one_off_query(query: String, callback: Callable = func(ctx: OneOffQueryResponseMessage)->void: return, save:bool = false) -> Error:
	if not is_connected_db():
		printerr("SpacetimeDBClient: Cannot call a one off query, not connected.")
		return ERR_CONNECTION_ERROR
	if save and not _can_save_one_off():
		printerr("SpacetimeDBClient: Saved one-off query requires no pending or active subscriptions.")
		return ERR_BUSY
	var request_id:= _next_request_id
	_next_request_id += 1
	var payload_data := OneOffQueryMessage.new(request_id, query)
	var message_bytes := _serializer.serialize_client_message(
		SpacetimeDBClientMessage.ONEOFF_QUERY,
		payload_data
	)
	if _connection and _connection._websocket:
		var err := _connection.send_bytes(message_bytes)
		if err != OK:
			printerr("SpacetimeDBClient: Error sending One-off query BSATN message: %s" % error_string(err))
		else:
			var pending: SpacetimeDBPendingOneOffQuery = SpacetimeDBPendingOneOffQuery.new(request_id,callback, save)
			_pending_one_off_query_callbacks.set(request_id, pending)
			print_log("SpacetimeDBClient: One-off query request sent successfully (BSATN), Query: %s" % query)

	return OK

func call_reducer(reducer_name: String, args: Array = [], types: Array = []) -> SpacetimeDBReducerCall:
	if not is_connected_db():
		printerr("SpacetimeDBClient: Cannot call reducer, not connected.")
		return SpacetimeDBReducerCall.fail(ERR_CONNECTION_ERROR)

	var args_bytes := _serializer._serialize_arguments(args, types)

	if _serializer.has_error():
		printerr("Failed to serialize args for %s: %s" % [reducer_name, _serializer.get_last_error()])
		return SpacetimeDBReducerCall.fail(ERR_PARSE_ERROR)

	var request_id := _next_request_id
	_next_request_id += 1

	var call_data := CallReducerMessage.new(reducer_name, args_bytes, request_id, 0)
	var message_bytes := _serializer.serialize_client_message(
		SpacetimeDBClientMessage.CALL_REDUCER,
		call_data
	)

	if _serializer.has_error():
		printerr("SpacetimeDBClient: Failed to serialize CallReducer message: %s" % _serializer.get_last_error())
		return SpacetimeDBReducerCall.fail(ERR_PARSE_ERROR)

	if debug_mode: print("DEBUG: call_reducer: Calling reducer '%s' with request id '%d' and message bytes: %s (argument bytes: %s)" % [reducer_name, request_id, message_bytes, args_bytes])

	# Access the internal _websocket peer directly (might need adjustment if _connection API changes)
	if _connection and _connection._websocket: # Basic check
		var err := _connection.send_bytes(message_bytes)
		if err != OK:
			print("SpacetimeDBClient: Error sending CallReducer JSON message: ", err)
			return SpacetimeDBReducerCall.fail(err)
		var reducer_call = SpacetimeDBReducerCall.create(self, request_id)
		_pending_reducer_call.set(request_id, reducer_call)
		reducer_call_sent.emit(request_id)
		return reducer_call

	print("SpacetimeDBClient: Internal error - WebSocket peer not available in connection.")
	return SpacetimeDBReducerCall.fail(ERR_CONNECTION_ERROR)

func call_procedure(procedure_name: String, args: Array = [], types: Array = [], return_type: StringName = &"") -> SpacetimeDBProcedureCall:
	if not is_connected_db():
		printerr("SpacetimeDBClient: Cannot call procedure, not connected.")
		return SpacetimeDBProcedureCall.fail(ERR_CONNECTION_ERROR)

	var args_bytes := _serializer._serialize_arguments(args, types)

	if _serializer.has_error():
		printerr("Failed to serialize args for %s: %s" % [procedure_name, _serializer.get_last_error()])
		return SpacetimeDBProcedureCall.fail(ERR_PARSE_ERROR)

	var request_id := _next_request_id
	_next_request_id += 1
	var call_data := CallProcedureMessage.new(procedure_name, args_bytes, request_id, 0)
	var message_bytes := _serializer.serialize_client_message(
		SpacetimeDBClientMessage.CALL_PROCEDURE,
		call_data
	)

	if _serializer.has_error():
		printerr("SpacetimeDBClient: Failed to serialize CallProcedure message: %s" % _serializer.get_last_error())
		return SpacetimeDBProcedureCall.fail(ERR_PARSE_ERROR)

	if debug_mode: print("DEBUG: call_procedure: Calling procedure '%s' with request id '%d' and message bytes: %s (argument bytes: %s)" % [procedure_name, request_id, message_bytes, args_bytes])

	# Access the internal _websocket peer directly (might need adjustment if _connection API changes)
	if _connection and _connection._websocket: # Basic check
		var err := _connection.send_bytes(message_bytes)
		if err != OK:
			print("SpacetimeDBClient: Error sending CallProcedure JSON message: ", err)
			return SpacetimeDBProcedureCall.fail(err)
		var procedure_call = SpacetimeDBProcedureCall.create(self, request_id, return_type)
		_pending_procedure_call.set(request_id, procedure_call)
		return procedure_call

	print("SpacetimeDBClient: Internal error - WebSocket peer not available in connection.")
	return SpacetimeDBProcedureCall.fail(ERR_CONNECTION_ERROR)
