package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"
)

// adminClientAndPath resolves a path argument to an absolute HDFS path,
// creating a client for the filesystem named in the path (if any).
func adminClientAndPath(rawPath string) (*hdfs.Client, string, error) {
	paths, nn, err := normalizePaths([]string{rawPath})
	if err != nil {
		return nil, "", err
	}

	client, err := getClient(nn)
	if err != nil {
		return nil, "", err
	}

	expanded, err := expandPaths(client, paths)
	if err != nil {
		return nil, "", err
	} else if len(expanded) == 0 {
		return nil, "", &os.PathError{"stat", rawPath, os.ErrNotExist}
	}

	return client, expanded[0], nil
}

// parseFlagValue extracts the value following an option such as -path.
func parseFlagValue(args []string, flag string) (string, []string, bool) {
	out := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		if args[i] == flag {
			if i+1 >= len(args) {
				return "", nil, false
			}
			rest := append(append([]string{}, out...), args[i+2:]...)
			return args[i+1], rest, true
		}
		out = append(out, args[i])
	}

	return "", args, false
}

// ec implements the read-only subset of `hdfs ec`.
func ec(args []string) {
	if len(args) == 0 {
		fatalWithUsage()
	}

	switch args[0] {
	case "-listPolicies":
		if len(args) > 1 {
			fatal(args[0] + ": Too many arguments")
		}

		client, err := getClient("")
		if err != nil {
			fatal(err)
		}

		policies, err := client.GetErasureCodingPolicies()
		if err != nil {
			fatal(err)
		}

		if len(policies) == 0 {
			fmt.Println("There is no erasure coding policies in the cluster.")
		} else {
			fmt.Println("Erasure Coding Policies:")
			for _, policy := range policies {
				fmt.Println(policy.String())
			}
		}
	case "-listCodecs":
		if len(args) > 1 {
			fatal(args[0] + ": Too many arguments")
		}

		client, err := getClient("")
		if err != nil {
			fatal(err)
		}

		codecs, err := client.GetErasureCodingCodecs()
		if err != nil {
			fatal(err)
		}

		if len(codecs) == 0 {
			fmt.Println("No erasure coding codecs are supported on the cluster.")
		} else {
			fmt.Println("Erasure Coding Codecs: Codec [Coder List]")
			for _, codec := range codecs {
				fmt.Printf("\t%s [%s]\n", strings.ToUpper(codec.Codec), strings.ToUpper(codec.Coders))
			}
		}
	case "-getPolicy":
		path, rest, ok := parseFlagValue(args[1:], "-path")
		if !ok || path == "" {
			fatal("Please specify the path with -path.")
		} else if len(rest) > 0 {
			fatal("-getPolicy: Too many arguments")
		}

		client, resolved, err := adminClientAndPath(path)
		if err != nil {
			fatal(err)
		}

		policy, err := client.GetErasureCodingPolicy(resolved)
		if err != nil {
			fatal(err)
		}

		if policy == nil {
			fmt.Printf("The erasure coding policy of %s is unspecified\n", path)
		} else {
			fmt.Println(policy.Name)
		}
	default:
		fatal("Unknown command: " + args[0])
	}
}

// crypto implements the read-only subset of `hdfs crypto`.
func crypto(args []string) {
	if len(args) != 1 || args[0] != "-listZones" {
		fatalWithUsage()
	}

	client, err := getClient("")
	if err != nil {
		fatal(err)
	}

	zones, err := client.ListEncryptionZones()
	if err != nil {
		fatal(err)
	}

	// Hadoop renders this with TableListing and hidden headers. Each column
	// is padded to its maximum width (plus one), and a space separates the
	// columns.
	pathWidth, keyWidth := 0, 0
	for _, zone := range zones {
		if len(zone.Path) > pathWidth {
			pathWidth = len(zone.Path)
		}
		if len(zone.KeyName) > keyWidth {
			keyWidth = len(zone.KeyName)
		}
	}

	for _, zone := range zones {
		fmt.Printf("%-*s %-*s\n", pathWidth+1, zone.Path, keyWidth+1, zone.KeyName)
	}

	// Hadoop prints the table with println, so there is always a trailing
	// blank line (even when there are no zones).
	fmt.Println()
}

// storagepolicies implements the read-only subset of `hdfs storagepolicies`.
func storagepolicies(args []string) {
	if len(args) == 0 {
		fatalWithUsage()
	}

	switch args[0] {
	case "-listPolicies":
		if len(args) > 1 {
			fatal(args[0] + ": Too many arguments")
		}

		client, err := getClient("")
		if err != nil {
			fatal(err)
		}

		policies, err := client.GetStoragePolicies()
		if err != nil {
			fatal(err)
		}

		fmt.Println("Block Storage Policies:")
		for _, policy := range policies {
			fmt.Printf("\t%s\n", policy.String())
		}
	case "-getStoragePolicy":
		path, rest, ok := parseFlagValue(args[1:], "-path")
		if !ok || path == "" {
			fatal("Please specify the path with -path.")
		} else if len(rest) > 0 {
			fatal("-getStoragePolicy: Too many arguments")
		}

		client, resolved, err := adminClientAndPath(path)
		if err != nil {
			fatal(err)
		}

		info, err := client.Stat(resolved)
		if err != nil {
			fmt.Fprintf(os.Stderr, "File/Directory does not exist: %s\n", path)
			status = 2
			return
		}

		fileInfo, ok := info.(*hdfs.FileInfo)
		if !ok {
			fatal("-getStoragePolicy is not supported for this filesystem")
		}

		policyID := fileInfo.StoragePolicyID()
		if policyID == 0 {
			fmt.Printf("The storage policy of %s is unspecified\n", path)
			return
		}

		policies, err := client.GetStoragePolicies()
		if err != nil {
			fatal(err)
		}

		for _, policy := range policies {
			if policy.ID == policyID {
				fmt.Printf("The storage policy of %s:\n%s\n", path, policy.String())
				return
			}
		}

		fatal("-getStoragePolicy is not supported for this filesystem")
	default:
		fatal("Unknown command: " + args[0])
	}
}

// haadmin implements the read-only `-getServiceState` command.
func haadmin(args []string) {
	if len(args) != 2 || args[0] != "-getServiceState" {
		fatalWithUsage()
	}

	address, err := resolveHANodeAddress(args[1])
	if err != nil {
		fatal(err)
	}

	client, err := getClient(address)
	if err != nil {
		fatal(err)
	}

	state, err := client.HAServiceState()
	if err != nil {
		fatal(err)
	}

	fmt.Println(string(state))
}

// resolveHANodeAddress turns a namenode ID (nn1) into its RPC address. A
// literal address is accepted as-is, which is convenient for non-HA clusters.
func resolveHANodeAddress(target string) (string, error) {
	if strings.Contains(target, "://") {
		u, err := url.Parse(target)
		if err != nil || u.Host == "" {
			return "", fmt.Errorf("invalid namenode address %q", target)
		}
		return u.Host, nil
	}

	if strings.Contains(target, ":") {
		return target, nil
	}

	conf, err := loadHadoopConf()
	if err != nil {
		return "", err
	}

	for _, nameservice := range splitCommaList(conf["dfs.nameservices"]) {
		for _, nnID := range splitCommaList(conf["dfs.ha.namenodes."+nameservice]) {
			if nnID != target {
				continue
			}

			address := conf["dfs.namenode.rpc-address."+nameservice+"."+nnID]
			if address != "" {
				return address, nil
			}
		}
	}

	return "", fmt.Errorf("Unknown namenode %q", target)
}

func splitCommaList(value string) []string {
	var result []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, part)
		}
	}

	return result
}

// dfsadmin implements the read-only subset of `hdfs dfsadmin -report`.
func dfsadmin(args []string) {
	if len(args) == 0 || args[0] != "-report" {
		fatalWithUsage()
	}

	var live, dead, decommissioning, enteringMaintenance, inMaintenance bool
	for _, arg := range args[1:] {
		switch arg {
		case "-live":
			live = true
		case "-dead":
			dead = true
		case "-decommissioning":
			decommissioning = true
		case "-enteringmaintenance":
			enteringMaintenance = true
		case "-inmaintenance":
			inMaintenance = true
		default:
			fatal("Unknown option: " + arg)
		}
	}

	listAll := !live && !dead && !decommissioning && !enteringMaintenance && !inMaintenance

	client, err := getClient("")
	if err != nil {
		fatal(err)
	}

	reportClient(client, listAll, live, dead, decommissioning, enteringMaintenance, inMaintenance)
}

func reportClient(client *hdfs.Client, listAll, live, dead, decommissioning, enteringMaintenance, inMaintenance bool) {
	fs, err := client.StatFs()
	if err != nil {
		fatal(err)
	}

	replicated, err := client.GetReplicatedBlockStats()
	if err != nil {
		fatal(err)
	}

	ecGroups, err := client.GetECBlockGroupStats()
	if err != nil {
		fatal(err)
	}

	safeMode, err := client.SafeMode()
	if err != nil {
		fatal(err)
	}

	if safeMode {
		fmt.Println("Safe mode is ON")
		if fs.BlocksInFuture > 0 {
			fmt.Println("\nWARNING: ")
			fmt.Println("Name node has detected blocks with generation stamps in future.")
			fmt.Printf("Forcing exit from safemode will cause %d byte(s) to be deleted.\n", fs.BlocksInFuture)
			fmt.Printf("If you are sure that the NameNode was started with the correct metadata files then you may proceed with '-safemode forceExit'\n\n")
		}
	}

	presentCapacity := fs.Used + fs.Remaining

	fmt.Printf("Configured Capacity: %d (%s)\n", fs.Capacity, byteDesc(fs.Capacity))
	fmt.Printf("Present Capacity: %d (%s)\n", presentCapacity, byteDesc(presentCapacity))
	fmt.Printf("DFS Remaining: %d (%s)\n", fs.Remaining, byteDesc(fs.Remaining))
	fmt.Printf("DFS Used: %d (%s)\n", fs.Used, byteDesc(fs.Used))

	usedPercent := 0.0
	if presentCapacity != 0 {
		usedPercent = float64(fs.Used) / float64(presentCapacity)
	}
	fmt.Printf("DFS Used%%: %.2f%%\n", usedPercent*100)

	fmt.Println("Replicated Blocks:")
	fmt.Printf("\tUnder replicated blocks: %d\n", replicated.LowRedundancy)
	fmt.Printf("\tBlocks with corrupt replicas: %d\n", replicated.CorruptBlocks)
	fmt.Printf("\tMissing blocks: %d\n", replicated.MissingBlocks)
	fmt.Printf("\tMissing blocks (with replication factor 1): %d\n", replicated.MissingReplOneBlocks)
	if replicated.HasHighestPrioLowRedundancyBlocks {
		fmt.Printf("\tLow redundancy blocks with highest priority to recover: %d\n", replicated.HighestPrioLowRedundancyBlocks)
	}
	fmt.Printf("\tPending deletion blocks: %d\n", replicated.PendingDeletionBlocks)

	fmt.Println("Erasure Coded Block Groups: ")
	fmt.Printf("\tLow redundancy block groups: %d\n", ecGroups.LowRedundancy)
	fmt.Printf("\tBlock groups with corrupt internal blocks: %d\n", ecGroups.CorruptBlockGroups)
	fmt.Printf("\tMissing block groups: %d\n", ecGroups.MissingBlockGroups)
	if ecGroups.HasHighestPrioLowRedundancyBlocks {
		fmt.Printf("\tLow redundancy blocks with highest priority to recover: %d\n", ecGroups.HighestPrioLowRedundancyBlocks)
	}
	fmt.Printf("\tPending deletion blocks: %d\n", ecGroups.PendingDeletionBlocks)

	fmt.Println()
	fmt.Println("-------------------------------------------------")

	if listAll || live {
		printDatanodeReports(client, hdfs.DatanodeReportLive, live, "Live")
	}
	if listAll || dead {
		printDatanodeReports(client, hdfs.DatanodeReportDead, dead, "Dead")
	}
	if listAll || decommissioning {
		printDatanodeReports(client, hdfs.DatanodeReportDecommissioning, decommissioning, "Decommissioning")
	}
	if listAll || enteringMaintenance {
		printDatanodeReports(client, hdfs.DatanodeReportEnteringMaintenance, enteringMaintenance, "Entering maintenance")
	}
	if listAll || inMaintenance {
		printDatanodeReports(client, hdfs.DatanodeReportInMaintenance, inMaintenance, "In maintenance")
	}
}

func printDatanodeReports(client *hdfs.Client, reportType hdfs.DatanodeReportType, listNodes bool, label string) {
	nodes, err := client.GetDatanodeReport(reportType)
	if err != nil {
		fatal(err)
	}

	if len(nodes) > 0 || listNodes {
		fmt.Printf("%s datanodes (%d):\n\n", label, len(nodes))
	}

	for _, node := range nodes {
		fmt.Println(formatDatanodeReport(node))
		fmt.Println()
	}
}

func formatDatanodeReport(node hdfs.DatanodeInfo) string {
	var b strings.Builder

	fmt.Fprintf(&b, "Name: %s", node.Address())
	if lookupName := lookupHostName(node.Address()); lookupName != "" {
		fmt.Fprintf(&b, " (%s)", lookupName)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "Hostname: %s\n", node.HostName)

	if node.Location != "" && node.Location != "/default-rack" {
		fmt.Fprintf(&b, "Rack: %s\n", node.Location)
	}
	if node.UpgradeDomain != "" {
		fmt.Fprintf(&b, "Upgrade domain: %s\n", node.UpgradeDomain)
	}

	fmt.Fprintf(&b, "Decommission Status : %s\n", node.DecommissionStatus())
	fmt.Fprintf(&b, "Configured Capacity: %d (%s)\n", node.Capacity, byteDesc(node.Capacity))
	fmt.Fprintf(&b, "DFS Used: %d (%s)\n", node.DfsUsed, byteDesc(node.DfsUsed))
	fmt.Fprintf(&b, "Non DFS Used: %d (%s)\n", node.NonDfsUsed, byteDesc(node.NonDfsUsed))
	fmt.Fprintf(&b, "DFS Remaining: %d (%s)\n", node.Remaining, byteDesc(node.Remaining))
	fmt.Fprintf(&b, "DFS Used%%: %s\n", formatPercent(node.DfsUsedPercent()))
	fmt.Fprintf(&b, "DFS Remaining%%: %s\n", formatPercent(node.RemainingPercent()))
	fmt.Fprintf(&b, "Configured Cache Capacity: %d (%s)\n", node.CacheCapacity, byteDesc(node.CacheCapacity))
	fmt.Fprintf(&b, "Cache Used: %d (%s)\n", node.CacheUsed, byteDesc(node.CacheUsed))
	fmt.Fprintf(&b, "Cache Remaining: %d (%s)\n", node.CacheCapacity-node.CacheUsed, byteDesc(node.CacheCapacity-node.CacheUsed))
	fmt.Fprintf(&b, "Cache Used%%: %s\n", formatPercent(node.CacheUsedPercent()))
	fmt.Fprintf(&b, "Cache Remaining%%: %s\n", formatPercent(node.CacheRemainingPercent()))
	fmt.Fprintf(&b, "Xceivers: %d\n", node.XceiverCount)

	if node.HasLastUpdate {
		fmt.Fprintf(&b, "Last contact: %s\n", formatJavaDate(node.LastUpdate))
	} else {
		fmt.Fprintf(&b, "Last contact: %s\n", formatJavaDate(time.Unix(0, 0)))
	}

	if node.HasBlockReport {
		fmt.Fprintf(&b, "Last Block Report: %s\n", formatJavaDate(node.LastBlockReport))
	} else {
		b.WriteString("Last Block Report: Never\n")
	}
	fmt.Fprintf(&b, "Num of Blocks: %d\n", node.NumBlocks)

	return b.String()
}

// byteDesc mirrors Hadoop's StringUtils.byteDesc.
func byteDesc(size uint64) string {
	if size < 1024 {
		return fmt.Sprintf("%d B", size)
	}

	return formatBinarySize(int64(size), 2) + "B"
}

// formatPercent mirrors DFSUtilClient.percent2String.
func formatPercent(fraction float64) string {
	return strconv.FormatFloat(fraction*100, 'f', 2, 64) + "%"
}

// formatJavaDate matches java.util.Date.toString.
func formatJavaDate(t time.Time) string {
	return t.Format("Mon Jan 02 15:04:05 MST 2006")
}

// lookupHostName mirrors NetUtils.getHostNameOfIP: it reverse-resolves the
// datanode's IP, falling back to the IP itself when no name is available.
func lookupHostName(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		host = address
	}

	if names, err := net.LookupAddr(host); err == nil && len(names) > 0 {
		return strings.TrimSuffix(names[0], ".")
	}

	return host
}

// snapshotDiff compares two snapshots of a directory.
func snapshotDiff(args []string) {
	if len(args) != 3 {
		fatalWithUsage()
	}

	client, snapshotRoot, err := adminClientAndPath(args[0])
	if err != nil {
		fatal(err)
	}

	report, err := client.SnapshotDiff(snapshotRoot, snapshotName(args[1]), snapshotName(args[2]))
	if err != nil {
		fmt.Fprintf(os.Stderr, "snapshotDiff: %s\n", err)
		status = 1
		return
	}

	fmt.Println(report.String())
}

// snapshotName normalizes the from/to arguments accepted by snapshotDiff.
func snapshotName(name string) string {
	if name == "." {
		return ""
	}

	name = strings.TrimPrefix(name, "/.snapshot/")
	name = strings.TrimPrefix(name, ".snapshot/")
	return name
}
