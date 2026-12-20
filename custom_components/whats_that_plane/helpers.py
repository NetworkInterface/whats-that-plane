def _get_path(data, path, default=None):
    """Retrieve a nested value without recursively traversing the data."""
    for part in path.split("/"):
        if isinstance(data, dict):
            if part not in data:
                return default
            data = data[part]
        elif isinstance(data, (list, tuple)):
            try:
                data = data[int(part)]
            except (ValueError, TypeError, IndexError):
                return default
        else:
            return default
    return data


def _set_path(data, path, value):
    """Set a nested dict value directly without recursive traversal."""
    parts = path.split("/")
    for part in parts[:-1]:
        next_val = data.get(part)
        if not isinstance(next_val, dict):
            next_val = {}
            data[part] = next_val
        data = next_val
    data[parts[-1]] = value
