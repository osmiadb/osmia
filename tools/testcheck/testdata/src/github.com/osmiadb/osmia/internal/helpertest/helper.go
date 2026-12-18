// Package helpertest is a helper package. testcheck checks none of its code,
// so the comment of testcheck may stand in it, and allows nothing.
package helpertest

func marked() {
	//testcheck:allow the helper runs beside the test // want `allows nothing here`
	go func() {}()
}
