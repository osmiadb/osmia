# shellcheck shell=bash
#
# The functions with which the workflows and the actions of the repository
# call gh. A step of bash sources this file:
#
#   . "$GITHUB_WORKSPACE/tools/ghretry/ghretry.sh"
#
# A call of the GitHub API fails at times on an error of the server (an
# HTTP status of 5xx), on a rate limit that a pause ends (a secondary rate
# limit, or an HTTP status of 429), or on an error of the network, and a
# later try of the same call passes. gh_retry tries such a call again a few
# times, with a pause before each try, and fails only when every try failed.
# A call that fails on another error, such as another 403, fails at once.

# gh_pauses are the seconds of the pause before each try after the first.
gh_pauses=(10 30 60)

# gh_transient matches the standard error of gh after an error that a later
# try can pass: an HTTP status of 5xx, a GraphQL query that the server could
# not finish, a secondary rate limit (an HTTP status of 403 from the REST
# API, or a GraphQL mutation that was submitted too quickly), an HTTP status
# of 429, and an error of the network.
gh_transient='HTTP 5[0-9][0-9]|Something went wrong while executing your query|secondary rate limit|submitted too quickly|HTTP 429|error connecting to|dial tcp|i/o timeout|connection reset|connection refused|TLS handshake timeout|unexpected EOF|Client\.Timeout'

# gh_retry runs gh with its arguments. After an error that gh_transient
# matches, it waits and tries again. It writes the standard output of the try
# that passed, and nothing of a try that failed, so that a try that failed
# after a part of its output (such as a page of --paginate) adds nothing. It
# returns the exit code of the last try.
#
# A try that writes (such as gh issue comment) may have written before its
# error, so a later try can write a second time. Use gh_create_issue to open
# an issue.
gh_retry() {
  local out err code pause
  out=$(mktemp)
  err=$(mktemp)
  for pause in "${gh_pauses[@]}" last; do
    code=0
    gh "$@" > "$out" 2> "$err" || code=$?
    cat "$err" >&2
    if [ "$code" -eq 0 ]; then
      cat "$out"
      break
    fi
    if [ "$pause" = last ] || ! grep -Eq "$gh_transient" "$err"; then
      break
    fi
    echo "gh $1 ${2:-} failed on an error of the server, a rate limit, or an error of the network, and tries again in $pause seconds" >&2
    sleep "$pause"
  done
  rm -f "$out" "$err"
  return "$code"
}

# gh_create_issue opens an issue with gh issue create, the title $1, and the
# other arguments. After an error that gh_transient matches, it waits and
# tries again, as gh_retry does. A try that failed may have opened the issue
# before its error. So before each later try, it looks for an open issue with
# the title, and when it finds one, it opens no other issue and returns 0.
gh_create_issue() {
  local title=$1 err list code pause number
  shift
  err=$(mktemp)
  list=$(mktemp)
  for pause in "${gh_pauses[@]}" last; do
    code=0
    gh issue create --title "$title" "$@" 2> "$err" || code=$?
    cat "$err" >&2
    if [ "$code" -eq 0 ] || [ "$pause" = last ] || ! grep -Eq "$gh_transient" "$err"; then
      break
    fi
    echo "gh issue create failed on an error of the server, a rate limit, or an error of the network; in $pause seconds, it looks for the issue, and opens it when it is not open" >&2
    sleep "$pause"
    if ! gh_retry issue list --state open --limit 1000 --json number,title --jq '.[] | [.number, .title] | @tsv' > "$list"; then
      code=1
      break
    fi
    number=$(awk -F '\t' -v t="$title" '$2 == t { print $1; exit }' "$list")
    if [ -n "$number" ]; then
      echo "the open issue $number has the title, so the try that failed opened it: $title" >&2
      code=0
      break
    fi
  done
  rm -f "$err" "$list"
  return "$code"
}
