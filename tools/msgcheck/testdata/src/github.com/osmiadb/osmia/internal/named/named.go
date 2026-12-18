// Package named declares a type of the audited list of the test.
package named

type Name struct {
	Text string
	At   int
}

func (n Name) IdentName() string { return n.Text }

// Make makes a Name in its own package, which the list allows.
func Make(s string) Name { return Name{Text: s} }

func rename(n *Name, s string) { n.Text = s }
