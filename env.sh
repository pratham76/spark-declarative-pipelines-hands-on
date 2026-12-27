# source this: picks a JDK 17+ and activates the project venv
_java_major() {
  "$1/bin/java" -version 2>&1 | awk -F'"' '/version/ { split($2, v, "."); print (v[1] == "1") ? v[2] : v[1]; exit }'
}
if [ -z "${JAVA_HOME:-}" ] || [ "$(_java_major "$JAVA_HOME" 2>/dev/null || echo 0)" -lt 17 ]; then
  _J="$(/usr/libexec/java_home -v 17+ 2>/dev/null || true)"   # macOS; elsewhere set JAVA_HOME to a JDK 17+
  [ -n "$_J" ] && export JAVA_HOME="$_J"
fi
[ -n "${JAVA_HOME:-}" ] && export PATH="$JAVA_HOME/bin:$PATH"
_HERE="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)"
source "$_HERE/.venv/bin/activate"
export SPARK_CONF_DIR="$_HERE/conf"
