package diskerr

func Corrupted(err error) error   { return err }
func WriteFailed(err error) error { return err }
func Defect(err error) error      { return err }
func Outside(err error) error     { return err }
