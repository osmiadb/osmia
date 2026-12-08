package diskerr

func Corrupted(err error) error   { return err }
func WriteFailed(err error) error { return err }
