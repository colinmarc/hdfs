package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/user"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/pborman/getopt"
)

// TODO: tree, expunge/trash

var (
	version string
	usage   = fmt.Sprintf(`Usage: %s COMMAND
The flags available are a subset of the POSIX ones, but should behave similarly.

Global options (accepted before or after the command):
  -D<key>=<value>  Override a Hadoop configuration property
  -fs <URI>        Override fs.defaultFS
  -conf <FILE>     Load an additional Hadoop XML configuration file

Valid commands:
  ls [-CadhqRrStuUe] [FILE]...
  rm [-f] [-r|-R] [-skipTrash] [-safely] FILE...
  expunge [-immediate]
  mv [-nT] SOURCE... DEST
  mkdir [-p] FILE...
  touch [-a] [-m] [-t TIMESTAMP] [-c] FILE...
  touchz FILE...
  chmod [-R] MODE FILE...
  chown [-R] OWNER[:GROUP] FILE...
  chgrp [-R] GROUP FILE...
  cat [-ignoreCrc] SOURCE...
  head [-n LINES | -c BYTES] SOURCE...
  tail [-f [-s MILLIS]] [-n LINES | -c BYTES] SOURCE...
  test [-defrszw] FILE...
  du [-svhx] FILE...
  df [-h] [FILE]...
  count [-qhvuexs] [-t TYPES] FILE...
  stat [FORMAT] FILE...
  find [FILE...] [-name PATTERN] [-iname PATTERN] [-print | -print0]
  checksum [-v] FILE...
  text [-ignoreCrc] SOURCE...
  get [-f] [-p] [-ignoreCrc] [-t THREADS] [-q QUEUE] SOURCE... DEST
  getmerge [-nl] [-skip-empty-file] SOURCE... DEST
  copyToLocal [-f] [-p] [-ignoreCrc] [-t THREADS] [-q QUEUE] SOURCE... DEST
  put [-f] [-p] [-d] [-l] [-t THREADS] [-q QUEUE] SOURCE... DEST
  copyFromLocal [-f] [-p] [-d] [-l] [-t THREADS] [-q QUEUE] SOURCE... DEST
  moveFromLocal [-f] [-p] [-d] [-l] [-t THREADS] [-q QUEUE] SOURCE... DEST
  moveToLocal SOURCE DEST
  appendToFile SOURCE... DEST
  cp [-f] [-p[topax]] [-d] [-t THREADS] [-q QUEUE] SOURCE... DEST
  rmdir [--ignore-fail-on-non-empty] DIR...
  truncate [-w] SIZE FILE...
  concat TARGET SOURCE...
  lsr [FILE]...
  rmr FILE...
  dus FILE...
  setrep [-Rw] REPLICATION FILE...
  allowSnapshot DIR
  disallowSnapshot DIR
  createSnapshot DIR [NAME]
  deleteSnapshot DIR NAME
  renameSnapshot DIR OLD NEW
  getfacl [-R] PATH...
  setfacl [-R] {-b|-k} [-m|-x ACL] PATH...
  setfacl [-R] --set ACL PATH...
  getfattr [-R] {-n NAME | -d} [-e ENC] PATH...
  setfattr {-n NAME [-v VALUE] | -x NAME} PATH...
  snapshotDiff DIR FROM TO
  dfsadmin -report [-live] [-dead] [-decommissioning] [-enteringmaintenance] [-inmaintenance]
  ec -listPolicies | -listCodecs | -getPolicy -path PATH
  crypto -listZones
  storagepolicies -listPolicies | -getStoragePolicy -path PATH
  haadmin -getServiceState NAMENODE
  usage [COMMAND...]
`, os.Args[0])

	lsOpts = getopt.New()
	lsl    = lsOpts.Bool('l')
	lsa    = lsOpts.Bool('a')
	lsh    = lsOpts.Bool('h')
	lsR    = lsOpts.Bool('R')
	lst    = lsOpts.Bool('t')
	lsu    = lsOpts.Bool('u')
	lsc    = lsOpts.Bool('c')
	lsU    = lsOpts.Bool('U')
	lsC    = lsOpts.Bool('C')
	lsD    = lsOpts.Bool('d')
	lsQ    = lsOpts.Bool('q')
	lsS    = lsOpts.Bool('S')
	lsRev  = lsOpts.Bool('r')
	lse    = lsOpts.Bool('e')

	rmOpts = getopt.New()
	rmr    = rmOpts.Bool('r')
	rmR    = rmOpts.Bool('R')
	rmf    = rmOpts.Bool('f')

	mvOpts = getopt.New()
	mvn    = mvOpts.Bool('n')
	mvT    = mvOpts.Bool('T')

	mkdirOpts = getopt.New()
	mkdirp    = mkdirOpts.Bool('p')

	testOpts = getopt.New()
	teste    = testOpts.Bool('e')
	testf    = testOpts.Bool('f')
	testd    = testOpts.Bool('d')
	testz    = testOpts.Bool('z')
	tests    = testOpts.Bool('s')
	testr    = testOpts.Bool('r')
	testw    = testOpts.Bool('w')

	touchOpts = getopt.New()
	touchc    = touchOpts.Bool('c')
	toucha    = touchOpts.Bool('a')
	touchm    = touchOpts.Bool('m')
	toucht    = touchOpts.String('t', "")

	chmodOpts = getopt.New()
	chmodR    = chmodOpts.Bool('R')

	chownOpts = getopt.New()
	chownR    = chownOpts.Bool('R')

	headOpts = getopt.New()
	headn    = headOpts.Int64('n', -1)
	headc    = headOpts.Int64('c', -1)

	tailOpts = getopt.New()
	tailn    = tailOpts.Int64('n', -1)
	tailc    = tailOpts.Int64('c', -1)
	tailf    = tailOpts.Bool('f')
	tails    = tailOpts.Int64('s', 5000)

	duOpts = getopt.New()
	dus    = duOpts.Bool('s')
	duh    = duOpts.Bool('h')
	duv    = duOpts.Bool('v')
	dux    = duOpts.Bool('x')

	dfOpts = getopt.New()
	dfh    = dfOpts.Bool('h')

	chgrpOpts = getopt.New()
	chgrpR    = chgrpOpts.Bool('R')

	countOpts = getopt.New()
	countQ    = countOpts.Bool('q')
	countH    = countOpts.Bool('h')
	countV    = countOpts.Bool('v')
	countU    = countOpts.Bool('u')
	countE    = countOpts.Bool('e')
	countX    = countOpts.Bool('x')
	countS    = countOpts.Bool('s')
	countT    = countOpts.String('t', "")

	cpOpts = getopt.New()
	cpf    = cpOpts.Bool('f')
	cpd    = cpOpts.Bool('d')
	cpT    = cpOpts.Int('t', 1)
	cpQ    = cpOpts.Int('q', defaultCopyQueueSize)

	putOpts = getopt.New()
	putf    = putOpts.Bool('f')
	putp    = putOpts.Bool('p')
	putd    = putOpts.Bool('d')
	putl    = putOpts.Bool('l')
	putT    = putOpts.Int('t', 1)
	putQ    = putOpts.Int('q', defaultCopyQueueSize)

	getOpts = getopt.New()
	getf    = getOpts.Bool('f')
	getp    = getOpts.Bool('p')
	getT    = getOpts.Int('t', 1)
	getQ    = getOpts.Int('q', defaultCopyQueueSize)

	truncateOpts = getopt.New()
	truncateW    = truncateOpts.Bool('w')

	checksumOpts = getopt.New()
	checksumV    = checksumOpts.Bool('v')

	getfaclOpts = getopt.New()
	getfaclR    = getfaclOpts.Bool('R')

	getfattrOpts = getopt.New()
	getfattrR    = getfattrOpts.Bool('R')
	getfattrN    = getfattrOpts.String('n', "")
	getfattrD    = getfattrOpts.Bool('d')
	getfattrE    = getfattrOpts.String('e', "text")

	setfattrOpts = getopt.New()
	setfattrN    = setfattrOpts.String('n', "")
	setfattrV    = setfattrOpts.String('v', "")
	setfattrX    = setfattrOpts.String('x', "")

	rmdirOpts   = getopt.New()
	rmdirIgnore = rmdirOpts.BoolLong("ignore-fail-on-non-empty", 0)

	setrepOpts = getopt.New()
	setrepR    = setrepOpts.Bool('R')
	setrepW    = setrepOpts.Bool('w')

	cachedClients map[string]*hdfs.Client = make(map[string]*hdfs.Client)
	status                                = 0
)

func init() {
	lsOpts.SetUsage(printHelp)
	rmOpts.SetUsage(printHelp)
	mvOpts.SetUsage(printHelp)
	touchOpts.SetUsage(printHelp)
	chmodOpts.SetUsage(printHelp)
	chownOpts.SetUsage(printHelp)
	headOpts.SetUsage(printHelp)
	tailOpts.SetUsage(printHelp)
	duOpts.SetUsage(printHelp)
	dfOpts.SetUsage(printHelp)
	getOpts.SetUsage(printHelp)
	truncateOpts.SetUsage(printHelp)
	checksumOpts.SetUsage(printHelp)
	testOpts.SetUsage(printHelp)
	chgrpOpts.SetUsage(printHelp)
	countOpts.SetUsage(printHelp)
	cpOpts.SetUsage(printHelp)
	putOpts.SetUsage(printHelp)
	getfaclOpts.SetUsage(printHelp)
	getfattrOpts.SetUsage(printHelp)
	setfattrOpts.SetUsage(printHelp)
	rmdirOpts.SetUsage(printHelp)
	setrepOpts.SetUsage(printHelp)
}

func main() {
	argv, err := extractGlobalOptions(os.Args[1:])
	if err != nil {
		fatal(err)
	}
	if len(argv) == 0 {
		fatalWithUsage()
	}

	command := argv[0]
	switch command {
	case "-v", "--version":
		fmt.Println("gohdfs version", version)
		os.Exit(0)
	case "ls":
		lsOpts.Parse(argv)

		// Like unix ls: sort by name by default, by time only with -t/-c/-u.
		timeMode := lsTimeName
		if *lst {
			timeMode = lsTimeModified
		} else if *lsc {
			timeMode = lsTimeChanged
		} else if *lsu {
			timeMode = lsTimeAccess
		}

		ls(lsOpts.Args(), lsOptions{
			long:             *lsl,
			all:              *lsa,
			humanReadable:    *lsh,
			recursive:        *lsR,
			timeMode:         timeMode,
			noSort:           *lsU,
			pathOnly:         *lsC,
			dirsAsFiles:      *lsD,
			hideNonPrintable: *lsQ,
			sortSize:         *lsS,
			reverse:          *lsRev,
			showECPolicy:     *lse,
		})
	case "rm":
		var skipTrash, safely bool
		argv, skipTrash = stripBoolFlag(argv, "-skipTrash", "--skipTrash")
		argv, safely = stripBoolFlag(argv, "-safely", "--safely")
		rmOpts.Parse(argv)
		rm(rmOpts.Args(), *rmr || *rmR, *rmf, rmOptions{
			skipTrash: skipTrash,
			safely:    safely,
		})
	case "expunge":
		var immediate bool
		argv, immediate = stripBoolFlag(argv, "-immediate", "--immediate")
		if len(argv) > 1 {
			fatalWithUsage()
		}
		expunge(immediate)
	case "mv":
		mvOpts.Parse(argv)
		mv(mvOpts.Args(), !*mvn, *mvT)
	case "mkdir":
		mkdirOpts.Parse(argv)
		mkdir(mkdirOpts.Args(), *mkdirp)
	case "touch":
		touchOpts.Parse(argv)
		touch(touchOpts.Args(), touchOptions{
			noCreate:   *touchc,
			accessOnly: *toucha,
			modOnly:    *touchm,
			timestamp:  *toucht,
		})
	case "chown":
		chownOpts.Parse(argv)
		chown(chownOpts.Args(), *chownR)
	case "chmod":
		chmodOpts.Parse(argv)
		chmod(chmodOpts.Args(), *chmodR)
	case "chgrp":
		chgrpOpts.Parse(argv)
		chgrp(chgrpOpts.Args(), *chgrpR)
	case "cat":
		var ignoreCrc bool
		argv, ignoreCrc = stripIgnoreCrc(argv)
		cat(argv[1:], ignoreCrc)
	case "appendToFile":
		appendToFile(argv[1:])
	case "copyFromLocal":
		putOpts.Parse(argv)
		put(putOpts.Args(), putOptions{
			force:       *putf,
			preserve:    *putp,
			directWrite: *putd,
			lazyPersist: *putl,
			threads:     *putT,
			queueSize:   *putQ,
		})
	case "copyToLocal":
		fallthrough
	case "get":
		var ignoreCrc bool
		argv, ignoreCrc = stripIgnoreCrc(argv)
		getOpts.Parse(argv)
		get(getOpts.Args(), getOptions{
			force:     *getf,
			preserve:  *getp,
			ignoreCrc: ignoreCrc,
			threads:   *getT,
			queueSize: *getQ,
		})
	case "head":
		headOpts.Parse(argv)
		printSection(headOpts.Args(), *headn, *headc, false)
	case "tail":
		tailOpts.Parse(argv)
		tail(tailOpts.Args(), *tailn, *tailc, *tailf, time.Duration(*tails)*time.Millisecond)
	case "du":
		duOpts.Parse(argv)
		du(duOpts.Args(), *dus, *duh, *duv, *dux)
	case "checksum":
		checksumOpts.Parse(argv)
		checksum(checksumOpts.Args(), *checksumV)
	case "getmerge":
		paths, addNewlines, skipEmpty, err := parseGetmergeArgs(argv[1:])
		if err != nil {
			fatal(err)
		}
		getmerge(paths, addNewlines, skipEmpty)
	case "put":
		putOpts.Parse(argv)
		put(putOpts.Args(), putOptions{
			force:       *putf,
			preserve:    *putp,
			directWrite: *putd,
			lazyPersist: *putl,
			threads:     *putT,
			queueSize:   *putQ,
		})
	case "moveFromLocal":
		putOpts.Parse(argv)
		moveFromLocal(putOpts.Args(), putOptions{
			force:       *putf,
			preserve:    *putp,
			directWrite: *putd,
			lazyPersist: *putl,
			threads:     *putT,
			queueSize:   *putQ,
		})
	case "moveToLocal":
		moveToLocal(argv[1:])
	case "cp":
		cpArgs, preserve, err := parseCpArgs(argv[1:])
		if err != nil {
			fatal(err)
		}
		cpOpts.Parse(append([]string{argv[0]}, cpArgs...))
		cp(cpOpts.Args(), *cpf, preserve, *cpT, *cpQ)
	case "rmdir":
		rmdirOpts.Parse(argv)
		rmdir(rmdirOpts.Args(), *rmdirIgnore)
	case "count":
		countOpts.Parse(argv)
		count(countOpts.Args(), countOptions{
			showQuota:        *countQ,
			humanReadable:    *countH,
			verbose:          *countV,
			showUsage:        *countU,
			showECPolicy:     *countE,
			excludeSnapshots: *countX,
			showSnapshots:    *countS,
			storageTypes:     *countT,
			showTypeQuota:    countOpts.IsSet('t'),
		})
	case "stat":
		stat(argv[1:])
	case "find":
		find(argv[1:])
	case "text":
		var ignoreCrc bool
		argv, ignoreCrc = stripIgnoreCrc(argv)
		text(argv[1:], ignoreCrc)
	case "concat":
		concat(argv[1:])
	case "lsr":
		lsOpts.Parse(append([]string{argv[0], "-R"}, argv[1:]...))
		ls(lsOpts.Args(), lsOptions{
			long:             *lsl,
			all:              *lsa,
			humanReadable:    *lsh,
			recursive:        true,
			timeMode:         lsTimeName,
			noSort:           *lsU,
			pathOnly:         *lsC,
			dirsAsFiles:      *lsD,
			hideNonPrintable: *lsQ,
			sortSize:         *lsS,
			reverse:          *lsRev,
			showECPolicy:     *lse,
		})
	case "rmr":
		var skipTrash, safely bool
		argv, skipTrash = stripBoolFlag(argv, "-skipTrash", "--skipTrash")
		argv, safely = stripBoolFlag(argv, "-safely", "--safely")
		rmOpts.Parse(append([]string{argv[0], "-r"}, argv[1:]...))
		rm(rmOpts.Args(), true, *rmf, rmOptions{
			skipTrash: skipTrash,
			safely:    safely,
		})
	case "dus":
		duOpts.Parse(append([]string{argv[0], "-s"}, argv[1:]...))
		du(duOpts.Args(), true, *duh, *duv, *dux)
	case "touchz":
		touchz(argv[1:])
	case "setrep":
		setrepOpts.Parse(argv)
		setrep(setrepOpts.Args(), *setrepR, *setrepW)
	case "allowSnapshot":
		allowSnapshot(argv[1:])
	case "disallowSnapshot":
		disallowSnapshot(argv[1:])
	case "createSnapshot":
		createSnapshot(argv[1:])
	case "deleteSnapshot":
		deleteSnapshot(argv[1:])
	case "renameSnapshot":
		renameSnapshot(argv[1:])
	case "snapshotDiff":
		snapshotDiff(argv[1:])
	case "dfsadmin":
		dfsadmin(argv[1:])
	case "ec":
		ec(argv[1:])
	case "crypto":
		crypto(argv[1:])
	case "storagepolicies":
		storagepolicies(argv[1:])
	case "haadmin":
		haadmin(argv[1:])
	case "getfacl":
		getfaclOpts.Parse(argv)
		getfacl(getfaclOpts.Args(), *getfaclR)
	case "setfacl":
		setfacl(argv[1:])
	case "getfattr":
		getfattrOpts.Parse(argv)
		getfattr(getfattrOpts.Args(), *getfattrR, *getfattrN, *getfattrD, *getfattrE)
	case "setfattr":
		setfattrOpts.Parse(argv)
		setfattr(setfattrOpts.Args(), *setfattrN, *setfattrV, *setfattrX)
	case "df":
		dfOpts.Parse(argv)
		df(dfOpts.Args(), *dfh)
	case "test":
		testOpts.Parse(argv)
		test(testOpts.Args(), *teste, *testf, *testd, *testz, *tests, *testr, *testw)
	case "truncate":
		truncateOpts.Parse(argv)
		truncate(truncateOpts.Args(), *truncateW)
	case "usage":
		printUsage(argv[1:])
	// it's a seeeeecret command
	case "complete":
		complete(argv)
	case "help", "-h", "-help", "--help":
		printHelp()
	default:
		fatalWithUsage("Unknown command:", command)
	}

	os.Exit(status)
}

func printHelp() {
	fmt.Fprintln(os.Stderr, usage)
	os.Exit(0)
}

func printUsage(args []string) {
	if len(args) == 0 {
		printHelp()
	}

	lines := strings.Split(usage, "\n")
	for _, arg := range args {
		name := strings.TrimPrefix(arg, "-")
		found := false
		for _, line := range lines {
			fields := strings.Fields(line)
			if len(fields) > 0 && fields[0] == name {
				fmt.Println(strings.TrimSpace(line))
				found = true
			}
		}

		if !found {
			fmt.Fprintf(os.Stderr, "Unknown command: %s\n", arg)
			status = 1
		}
	}
}

func fatal(msg ...interface{}) {
	fmt.Fprintln(os.Stderr, msg...)
	os.Exit(1)
}

func fatalWithUsage(msg ...interface{}) {
	if len(msg) > 0 {
		fmt.Fprintln(os.Stderr, append(msg, "\n"+usage)...)
	} else {
		fmt.Fprintln(os.Stderr, usage)
	}

	os.Exit(2)
}

func getClient(namenode string) (*hdfs.Client, error) {
	if namenode == "" && confOverrides["fs.defaultFS"] == "" {
		namenode = os.Getenv("HADOOP_NAMENODE")
	}

	cacheKey := namenode + "\x00" + globalOptionsKey()
	if cachedClients[cacheKey] != nil {
		return cachedClients[cacheKey], nil
	}

	conf, err := loadHadoopConf()
	if err != nil {
		return nil, fmt.Errorf("Problem loading configuration: %s", err)
	}

	options := hdfs.ClientOptionsFromConf(conf)
	if namenode != "" {
		// A namenode may be given as a nameservice in a federated cluster.
		if nns := conf.NamenodesForNameservice(namenode); nns != nil {
			options.Addresses = nns
		} else {
			options.Addresses = strings.Split(namenode, ",")
		}
	}

	if options.Addresses == nil {
		return nil, errors.New("Couldn't find a namenode to connect to. You should specify hdfs://<namenode>:<port> in your paths. Alternatively, set HADOOP_NAMENODE or HADOOP_CONF_DIR in your environment.")
	}

	if options.KerberosClient != nil {
		options.KerberosClient, err = getKerberosClient()
		if err != nil {
			return nil, fmt.Errorf("Problem with kerberos authentication: %s", err)
		}
	} else {
		options.User = os.Getenv("HADOOP_USER_NAME")
		if options.User == "" {
			u, err := user.Current()
			if err != nil {
				return nil, fmt.Errorf("Couldn't determine user: %s", err)
			}

			options.User = u.Username
		}
	}

	// Set some basic defaults.
	dialFunc := (&net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 5 * time.Second,
		DualStack: true,
	}).DialContext

	options.NamenodeDialFunc = dialFunc
	options.DatanodeDialFunc = dialFunc

	// Pipeline recovery mirrors the Java client. It can be disabled for
	// debugging with HDFS_DATANODE_RECOVERY=0.
	options.DatanodeRecovery = !isFalseEnv("HDFS_DATANODE_RECOVERY")

	// An idle timeout prevents a stalled datanode from hanging the command.
	// dfs.client.socket-timeout (set by ClientOptionsFromConf) wins when
	// present; otherwise use Hadoop's 60 second default.
	if options.DatanodeReadTimeout == 0 {
		options.DatanodeReadTimeout = 60 * time.Second
	}

	c, err := hdfs.NewClient(options)
	if err != nil {
		return nil, fmt.Errorf("Couldn't connect to namenode: %s", err)
	}

	cachedClients[cacheKey] = c
	return c, nil
}

func isFalseEnv(name string) bool {
	switch strings.ToLower(os.Getenv(name)) {
	case "0", "false", "no", "off":
		return true
	default:
		return false
	}
}
