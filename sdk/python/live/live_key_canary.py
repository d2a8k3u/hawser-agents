import os
import sys
from pathlib import Path

KEY_VARIABLES = (
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "OLLAMA_API_KEY",
)


def contains_any_key(content: bytes, keys: list[str]) -> bool:
    return any(key.encode() in content for key in keys)


def main(paths: list[str]) -> int:
    keys = [os.environ[name] for name in KEY_VARIABLES if os.environ.get(name)]
    if not keys:
        print("FAIL no key variable is set")
        return 1
    leaks = [path for path in paths if contains_any_key(Path(path).read_bytes(), keys)]
    for path in leaks:
        print(f"FAIL key found in {path}")
    if leaks:
        return 1
    print(f"ok: no key in {len(paths)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
