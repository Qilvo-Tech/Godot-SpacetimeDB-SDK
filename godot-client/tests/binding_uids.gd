extends SceneTree

func _initialize() -> void:
	var gen := SpacetimeCodegen.new("res://bindings/./")
	# Pin the existing algorithm independently of the test directory.
	var id := gen._stable_uid_id("res://bindings/type.gd")
	if gen._schema_path != "res://bindings" or id != 3815375304672406911:
		quit(1)
		return

	var dir := DirAccess.create_temp("binding-uids")
	var path := dir.get_current_dir().path_join("type.gd")
	var scripts: Dictionary[String, String] = {path: "extends Resource"}
	var uid := gen._stable_uid_id(path)
	var ok := gen._write_bindings(scripts).size() == 1 and gen.bindings_changed
	var original := FileAccess.get_file_as_string(path + ".uid")
	gen.bindings_changed = false
	ok = ok and gen._write_bindings(scripts).size() == 1 and not gen.bindings_changed
	scripts[path] += "\nvar new_field: int"
	ok = ok and gen._write_bindings(scripts).size() == 1 and gen.bindings_changed
	ok = ok and FileAccess.get_file_as_string(path + ".uid") == original
	ResourceUID.remove_id(uid)
	dir.remove("type.gd")
	dir.remove("type.gd.uid")
	ok = ok and gen._write_bindings(scripts).size() == 1 and ResourceUID.get_id_path(uid) == path
	ok = ok and FileAccess.get_file_as_string(path + ".uid") == original

	# A collision on the last script must leave the first one untouched.
	var other := dir.get_current_dir().path_join("other.gd")
	var conflict := gen._stable_uid_id(other)
	ResourceUID.add_id(conflict, path)
	var before := scripts[path]
	scripts[path] = "changed"
	scripts[other] = "extends Resource"
	ok = ok and gen._write_bindings(scripts).is_empty()
	ok = ok and FileAccess.get_file_as_string(path) == before and not FileAccess.file_exists(other)
	ResourceUID.remove_id(conflict)
	ResourceUID.remove_id(uid)
	print("BINDING_UID_CHECK passed=", ok)
	quit(0 if ok else 1)
