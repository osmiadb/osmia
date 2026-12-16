// Package ghretry holds ghretry.sh, the functions of bash with which the
// workflows and the actions of the repository call gh, and its tests.
//
// A call of the GitHub API fails at times on an error of the server (an HTTP
// status of 5xx), on a rate limit that a pause ends (a secondary rate limit,
// or an HTTP status of 429), or on an error of the network, and a later try
// of the same call passes. gh_retry runs gh, and tries such a call again a
// few times, with a pause before each try. It fails only when every try
// failed. A call that fails on another error, such as another 403, fails at
// once. gh_create_issue opens an issue in the same way, and before each try
// after the first, it looks for an open issue with the title: a try that
// failed may have opened the issue before its error, and the issue is opened
// once.
//
// A step of bash sources the file:
//
//	. "$GITHUB_WORKSPACE/tools/ghretry/ghretry.sh"
package ghretry
