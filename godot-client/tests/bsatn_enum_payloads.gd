extends SceneTree

class PrimitivePayload extends RustEnum:
	const enum_options: Array[StringName] = [&"I16", &"F64", &"Bool", &"String", &"vec_I16", &"vec_U8", &"opt_I16", &"opt_vec_U8"]

class NestedPayload extends RustEnum:
	const enum_options: Array[StringName] = [&"PrimitivePayload"]

var _checks: int = 0
var _failures: int = 0


func _initialize() -> void:
	_check_payload(_primitive(0, 101), "0065003412", "i16 width and trailing field")
	_check_payload(_primitive(0, -32768), "0000803412", "signed i16 minimum")
	_check_payload(_primitive(0, 32767), "00ff7f3412", "signed i16 maximum")
	_check_payload(_primitive(1, 1.0), "01000000000000f03f3412", "f64 width and trailing field")
	_check_payload(_primitive(2, false), "02003412", "false payload")
	_check_payload(_primitive(2, true), "02013412", "true payload")
	_check_payload(_primitive(3, ""), "03000000003412", "empty string payload")
	_check_payload(_primitive(3, "A"), "0301000000413412", "string payload")
	_check_payload(_primitive(0, 0), "0000003412", "zero")
	_check_payload(_primitive(4, [1, -2]), "04020000000100feff3412", "i16 vector")
	_check_payload(_primitive(4, []), "04000000003412", "empty vector")
	_check_payload(_primitive(5, PackedByteArray([255])), "0501000000ff3412", "packed bytes")
	_check_payload(_primitive(6, Option.some(0)), "060000003412", "present zero")
	_check_payload(_primitive(6, Option.none()), "06013412", "absent")
	_check_payload(_primitive(7, Option.some(PackedByteArray([1]))), "070001000000013412", "optional bytes")
	_check_invalid_tags()
	var nested: NestedPayload = NestedPayload.new()
	nested.value = 0
	nested.data = _primitive(0, 101)
	_check_payload(nested, "000065003412", "nested enum payload")
	print("ENUM_PAYLOAD_CHECK ", JSON.stringify({"checks": _checks, "failures": _failures}))
	quit(0 if _failures == 0 else 1)


func _primitive(tag: int, payload: Variant) -> PrimitivePayload:
	var value: PrimitivePayload = PrimitivePayload.new()
	value.value = tag
	value.data = payload
	return value


func _check_payload(value: RustEnum, expected_hex: String, label: String) -> void:
	var serializer: BSATNSerializer = BSATNSerializer.new(null)
	var actual: PackedByteArray = serializer._serialize_arguments(
		[value, 0x1234], [&"Payload", &"U16"],
	)
	_checks += 1
	if serializer.has_error() or actual.hex_encode() != expected_hex:
		_failures += 1
		push_error("ENUM_PAYLOAD_CHECK: %s expected=%s actual=%s error=%s" % [
			label, expected_hex, actual.hex_encode(), serializer.get_last_error(),
		])
		return
	if value is PrimitivePayload:
		var reader := BSATNDeserializer.new(null, null)
		var stream := StreamPeerBuffer.new()
		stream.data_array = actual
		var decoded := PrimitivePayload.new()
		reader._populate_enum_from_bytes(stream, decoded)
		_checks += 1
		var matches: bool = decoded.value == value.value and typeof(decoded.data) == typeof(value.data)
		if matches:
			matches = decoded.data.data == value.data.data if value.data is Option else decoded.data == value.data
		if not matches or reader.has_error() or stream.get_u16() != 0x1234:
			_failures += 1
			push_error("Enum read-back failed for " + label)


func _check_invalid_tags() -> void:
	var writer := BSATNSerializer.new(null)
	for invalid in [_primitive(-1, 1), _primitive(255, 1), _primitive(4, 42)]:
		_checks += 1
		var bytes := writer._serialize_arguments([invalid], [&"Payload"])
		if not writer.has_error() or not bytes.is_empty():
			_failures += 1
	var stream := StreamPeerBuffer.new()
	stream.data_array = PackedByteArray([255])
	var reader := BSATNDeserializer.new(null, null)
	reader._populate_enum_from_bytes(stream, PrimitivePayload.new())
	_checks += 1
	if not reader.has_error():
		_failures += 1
