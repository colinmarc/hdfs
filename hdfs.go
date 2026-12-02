/*
Package hdfs provides a native, idiomatic interface to HDFS. It speaks the
Hadoop protobuf RPC protocol directly to the namenode and the data-transfer
protocol directly to datanodes, so it needs no JVM or Hadoop installation.

The client supports simple authentication, Kerberos, delegation tokens (with
automatic renewal), SASL integrity/privacy, and AES-CTR data-transfer
encryption, and works with Hadoop 2.2.x through 3.x. Where possible, it mimics
the functionality and signatures of the standard `os` package, including
os.FileInfo and os.PathError.

The canonical repository is github.com/wgzhao/hdfs; the Go module path remains
github.com/colinmarc/hdfs/v2 for compatibility, and the former colinmarc/hdfs
location redirects to the canonical repository.

Example:

	client, _ := hdfs.New("namenode:8020")

	file, _ := client.Open("/mobydick.txt")

	buf := make([]byte, 59)
	file.ReadAt(buf, 48847)

	fmt.Println(string(buf))
	// => Abominable are the tumblers into which he pours his poison.
*/
package hdfs
