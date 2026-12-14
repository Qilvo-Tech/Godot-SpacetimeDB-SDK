<p align="center">
  <img src="https://github.com/user-attachments/assets/41dd6587-9f3c-45cd-b6b4-e144dc4338ac" alt="godot-spacetimedb_128" width="128">
</p>

## SpacetimeDB Godot SDK for SpacetimeDB 2.3.0+

> Tested with: `Godot 4.6.1+` and `SpacetimeDB 2.3.0+`

This SDK provides the necessary tools to integrate your Godot Engine project with a SpacetimeDB backend, enabling real-time data synchronization and server interaction directly from your Godot client.

## Documentation

-   [How to install the SpacetimeDB SDK addon](docs/installation.md)
-   [Quick Start guide](docs/quickstart.md)
-   [API Reference](docs/api.md)
-   [Steam sign-in with GodotSteam (SpacetimeAuth)](docs/spacetimeauth-godotsteam.md)

## Generated bindings and version control

Choose one policy for the whole `spacetime_bindings/schema/` directory.

- Commit the generated scripts together with their `.gd.uid` files.
- Ignore the directory and regenerate it before importing scenes or exporting on a fresh checkout.

The generator derives each UID from the script's project-relative `res://` path.
Changing fields or regenerating from an empty directory preserves the UID.
Renaming a generated script, changing a module alias that affects filenames, or
moving the output directory changes the path. Update references as part of that move.
For headless generation, treat an empty file list as failure and skip stale file cleanup.

## Limitations & TODO

-   **Error Handling:** Can be improved
-   **Configuration:** More options could be added (timeouts)
-   **Reconnection:** Reconnect and recreate subscriptions in the application. This client does not resume a dropped session automatically.
-   **Tables and Views without Primary_key:** only the Insert and Delete callbacks get called. Data will not be saved inside the local DB.

## Contributing

Code of Conduct: Adhere to the Godot [Code of Conduct](https://godotengine.org/code-of-conduct/) and [GDScript style guide](https://docs.godotengine.org/en/4.4/tutorials/scripting/gdscript/gdscript_styleguide.html). As a contributor, it is important to respect and follow these to maintain positive collaboration and clean code.

## License

This project is licensed under the MIT License.
