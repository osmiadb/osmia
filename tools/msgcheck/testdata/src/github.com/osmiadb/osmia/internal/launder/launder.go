package launder

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/named"
)

type bad struct{ s string } // want `bad: the type implements dberr.Named`

func (b bad) IdentName() string { return b.s }

type ptrBad struct{} // want `ptrBad: the type implements dberr.Named`

func (*ptrBad) IdentName() string { return "" }

type Embeds struct{ named.Name } // want `Embeds: the type implements dberr.Named`

type alias = bad

type withName interface{ IdentName() string }

type same struct {
	Text string
	At   int
}

func launder(s string, n named.Name, p *named.Name, e Embeds, ss []string) dberr.Ident {
	_ = named.Name{Text: s}       // want `is made only in its own package`
	_ = &named.Name{s, 1}         // want `is made only in its own package`
	_ = []named.Name{{Text: s}}   // want `is made only in its own package`
	_ = named.Name(same{Text: s}) // want `is made only in its own package`
	_ = (*named.Name)(&same{})    // want `is made only in its own package`
	n.Text = s                    // want `is made only in its own package`
	p.Text += s                   // want `is made only in its own package`
	e.Text = s                    // want `is made only in its own package`
	q := &n.Text                  // want `is made only in its own package`
	for _, n.Text = range ss {    // want `is made only in its own package`
	}
	*q = s
	n.At = 2
	var z named.Name
	_ = z == named.Name{}
	_ = z.Text
	_ = named.Make(s)
	var w withName = n
	_ = w
	return dberr.IdentOf(n)
}
