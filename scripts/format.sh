#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if ! command -v clang-format >/dev/null 2>&1; then
  echo "clang-format not found. Install with: brew install clang-format"
  exit 1
fi

files=()
while IFS= read -r -d '' f; do
  files+=("$f")
done < <(find app include src -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.c' -o -name '*.cc' -o -name '*.cpp' \) -print0 | sort -z)

if [[ ${#files[@]} -eq 0 ]]; then
  echo "No C/C++ sources found."
  exit 0
fi

case "${1:-format}" in
  format)
    clang-format -i "${files[@]}"
    echo "Formatted ${#files[@]} files."
    ;;
  check)
    bad=0
    for f in "${files[@]}"; do
      if ! clang-format --dry-run --Werror "$f" >/dev/null 2>&1; then
        echo "Needs format: $f"
        bad=1
      fi
    done
    if [[ "$bad" -ne 0 ]]; then
      echo "Formatting issues found. Run: ./scripts/format.sh"
      exit 1
    fi
    echo "Formatting OK (${#files[@]} files)."
    ;;
  *)
    echo "Usage: $0 [format|check]"
    exit 1
    ;;
esac
