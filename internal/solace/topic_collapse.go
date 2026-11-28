package solace

import "strings"

// topicNode is one level in a tree of observed topics.
type topicNode struct {
	children map[string]*topicNode
	stats    *topicStats // non-nil if an observed topic ends at this level
}

func (n *topicNode) child(level string) *topicNode {
	if n.children == nil {
		n.children = make(map[string]*topicNode)
	}
	c := n.children[level]
	if c == nil {
		c = &topicNode{}
		n.children[level] = c
	}
	return c
}

func (n *topicNode) addStats(s *topicStats) {
	if n.stats == nil {
		n.stats = &topicStats{}
	}
	n.stats.Count += s.Count
	n.stats.TotalSize += s.TotalSize
	n.stats.Topics += s.Topics
}

// merge folds o (and its subtree) into n.
func (n *topicNode) merge(o *topicNode) {
	if o.stats != nil {
		n.addStats(o.stats)
	}
	for level, oc := range o.children {
		n.child(level).merge(oc)
	}
}

// collapse replaces the children of every node that has more than
// maxFanout distinct children by a single `*` child holding their merged
// subtrees. Merging happens before descending, so a high-fanout level
// below a collapsed one (e.g. orders/<id>/items/<id>) is detected on the
// union of the merged subtrees.
func (n *topicNode) collapse(maxFanout int) {
	if len(n.children) > maxFanout {
		star := &topicNode{}
		for _, c := range n.children {
			star.merge(c)
		}
		n.children = map[string]*topicNode{"*": star}
	}
	for _, c := range n.children {
		c.collapse(maxFanout)
	}
}

// flatten adds n's subtree to out, keyed by topic; path is the topic of n.
func (n *topicNode) flatten(path string, out map[string]*topicStats) {
	if n.stats != nil {
		out[path] = n.stats
	}
	for level, c := range n.children {
		c.flatten(path+"/"+level, out)
	}
}

// collapseTopics groups topics on levels with high fan-out: wherever more
// than maxFanout distinct values occur at one level under the same
// parent, they are replaced by `*` and aggregated. Low-fanout branches
// are kept apart, so IDs at different depths in different branches are
// handled independently. The keys of the result are concrete topics or
// Solace subscription patterns using single-level `*` wildcards.
func collapseTopics(topics map[string]*topicStats, maxFanout int) map[string]*topicStats {
	root := &topicNode{}
	for t, s := range topics {
		n := root
		for level := range strings.SplitSeq(t, "/") {
			n = n.child(level)
		}
		n.addStats(s)
	}
	root.collapse(maxFanout)
	out := make(map[string]*topicStats)
	for level, c := range root.children {
		c.flatten(level, out)
	}
	return out
}
