package yu

import (
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"
)

type routeEntry struct {
	authBeforeBody bool
	metric         *metric
	dag            *CompiledDAG
	scheduler      *PartitionScheduler
	timeout        time.Duration
	bodyLimit      int64
	internal       bool
	trailingSlash  bool
	parts          []string     // parsed pattern, computed once at registration
	raw            http.Handler // non-nil for Raw/Handle routes; bypasses the DAG
}

type router struct {
	roots   map[string]*node
	entries map[string]*routeEntry
}

// newRouter returns a new router
func newRouter() *router {
	return &router{
		roots:   make(map[string]*node),
		entries: make(map[string]*routeEntry),
	}
}

// parsePattern parses pattern into parts
func parsePattern(pattern string) []string {
	vs := strings.Split(pattern, "/")
	parts := make([]string, 0)
	for _, item := range vs {
		if item != "" {
			parts = append(parts, item)
			if item[0] == '*' {
				break
			}
		}
	}
	return parts
}

// addRoute adds route to router
func (r *router) addRoute(method string, pattern string, entry *routeEntry) {
	if pattern == "" {
		panic("yu: route pattern must not be empty")
	}

	parts := parsePattern(pattern)
	key := method + "-" + pattern

	root, ok := r.roots[method]
	if !ok {
		root = &node{}
		r.roots[method] = root
	}

	leaf := root.insert(pattern, parts, 0)
	entry.parts = parts
	entry.trailingSlash = strings.HasSuffix(pattern, "/")
	leaf.entry = entry
	r.entries[key] = entry
}

// getRoute returns the compiled entry and path parameters for the request.
func (r *router) getRoute(method string, path string) (*routeEntry, map[string]string) {
	root := r.roots[method]
	if root == nil && method != http.MethodHead {
		return nil, nil
	}

	searchParts := parsePattern(path)
	var n *node
	if root != nil {
		n = root.search(searchParts, 0)
	}
	if n == nil && method == http.MethodHead && r.roots[http.MethodGet] != nil {
		n = r.roots[http.MethodGet].search(searchParts, 0)
	}
	if n == nil || n.entry == nil {
		return nil, nil
	}

	// Static routes keep params nil; the map is allocated only when the
	// matched pattern actually contains a wildcard.
	entry := n.entry
	var params map[string]string
	for index, part := range entry.parts {
		if index >= len(searchParts) {
			break
		}
		switch part[0] {
		case ':':
			if params == nil {
				params = make(map[string]string, 2)
			}
			params[part[1:]] = searchParts[index]
		case '*':
			if params == nil {
				params = make(map[string]string, 1)
			}
			if len(part) > 1 {
				params[part[1:]] = strings.Join(searchParts[index:], "/")
			}
			return entry, params
		}
	}
	return entry, params
}

// allowedMethods returns the sorted methods that have a route matching path.
func (r *router) allowedMethods(path string) []string {
	searchParts := parsePattern(path)
	methods := make([]string, 0, len(r.roots))
	for method, root := range r.roots {
		if n := root.search(searchParts, 0); n != nil && n.entry != nil {
			methods = append(methods, method)
		}
	}
	if slices.Contains(methods, http.MethodGet) && !slices.Contains(methods, http.MethodHead) {
		methods = append(methods, http.MethodHead)
	}
	sort.Strings(methods)
	return methods
}

// markInternal flags a route so it is hidden from the topology inspector.
func (r *router) markInternal(method, pattern string) {
	if entry, ok := r.entries[method+"-"+pattern]; ok {
		entry.internal = true
	}
}

// canonicalLocation changes only trailing slashes. Keep escaped path data
// and the original query, and never emit a network-path reference.
func canonicalLocation(u *url.URL, slash bool) string {
	path := u.EscapedPath()
	target := strings.TrimRight(path, "/")
	if target == "" {
		target = "/"
	} else if slash {
		target += "/"
	}
	if target == path {
		return ""
	}
	target = "/" + strings.TrimLeft(target, "/")
	if u.RawQuery != "" || u.ForceQuery {
		target += "?" + u.RawQuery
	}
	return target
}
