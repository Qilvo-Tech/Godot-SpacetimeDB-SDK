extends SceneTree

func _initialize() -> void:
	var uuid := "00112233445566778899aabbccddeeff"
	var writer := BSATNSerializer.new(null)
	var bytes := writer._serialize_arguments([uuid, 42], ["__uuid__", "U8"])
	var reader := BSATNDeserializer.new(null, null)
	var stream := StreamPeerBuffer.new()
	stream.data_array = bytes
	var ok := bytes.hex_encode() == "ffeeddccbbaa998877665544332211002a" and not writer.has_error()
	ok = ok and reader._parse_generic_type(stream, &"__uuid__") == uuid and stream.get_u8() == 42
	for invalid in ["", "0000", uuid + "00", "x" + uuid.substr(1), "-" + uuid.substr(1), "+" + uuid.substr(1), 123]:
		var rejected := writer._serialize_arguments([invalid], ["__uuid__"])
		ok = ok and writer.has_error() and rejected.is_empty()
	print("UUID_CHECK ", ok)
	quit(0 if ok else 1)
