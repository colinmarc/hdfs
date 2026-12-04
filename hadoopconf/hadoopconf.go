// Package hadoopconf provides utilities for reading and parsing Hadoop's xml
// configuration files.
package hadoopconf

import (
	"encoding/xml"
	"fmt"
	"io/ioutil"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

type property struct {
	Name  string `xml:"name"`
	Value string `xml:"value"`
}

type propertyList struct {
	Property []property `xml:"property"`
}

var confFiles = []string{"core-site.xml", "hdfs-site.xml", "mapred-site.xml"}

// defaultConfDir is where the Hadoop packages shipped by most Linux
// distributions (and by Cloudera and Ambari) install their configuration.
const defaultConfDir = "/etc/hadoop/conf"

// HadoopConf represents a map of all the key value configutation
// pairs found in a user's hadoop configuration files.
type HadoopConf map[string]string

// LoadFromEnvironment tries to locate the Hadoop configuration files based on
// the environment, and returns a HadoopConf object representing the parsed
// configuration.
//
// Directories are searched in this order:
//
//   - $HADOOP_CONF_DIR
//   - $HADOOP_HOME/etc/hadoop (the layout used by Hadoop 2.x and later)
//   - $HADOOP_HOME/conf (the older Hadoop 1.x and CDH 5 layout)
//   - /etc/hadoop/conf (the location used by most Linux packages), on
//     non-Windows systems
//
// If no configuration can be found, it returns a nil map. If the configuration
// files exist but there was an error opening or parsing them, that is returned
// as well.
func LoadFromEnvironment() (HadoopConf, error) {
	for _, dir := range confDirs() {
		if conf, err := Load(dir); conf != nil || err != nil {
			return conf, err
		}
	}

	return nil, nil
}

// confDirs returns the candidate configuration directories, in priority order.
func confDirs() []string {
	var dirs []string

	if dir := os.Getenv("HADOOP_CONF_DIR"); dir != "" {
		dirs = append(dirs, dir)
	}

	if home := os.Getenv("HADOOP_HOME"); home != "" {
		dirs = append(dirs, filepath.Join(home, "etc", "hadoop"))
		dirs = append(dirs, filepath.Join(home, "conf"))
	}

	if runtime.GOOS != "windows" {
		dirs = append(dirs, defaultConfDir)
	}

	return dirs
}

// Load returns a HadoopConf object representing configuration from the
// specified path. It will parse core-site.xml, hdfs-site.xml, and
// mapred-site.xml.
//
// If no configuration files could be found, Load returns a nil map. If the
// configuration files exist but there was an error opening or parsing them,
// that is returned as well.
func Load(path string) (HadoopConf, error) {
	var conf HadoopConf

	for _, file := range confFiles {
		fileConf, err := LoadFile(filepath.Join(path, file))
		if err != nil {
			return conf, err
		} else if fileConf == nil {
			continue
		}

		if conf == nil {
			conf = make(HadoopConf)
		}

		for name, value := range fileConf {
			conf[name] = value
		}
	}

	return conf, nil
}

// LoadFile reads a single Hadoop XML configuration file (for example the
// file passed to Hadoop's -conf option) and returns its properties.
//
// If the file does not exist, LoadFile returns a nil map and a nil error.
func LoadFile(path string) (HadoopConf, error) {
	data, err := ioutil.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	pList := propertyList{}
	if err := xml.Unmarshal(data, &pList); err != nil {
		return nil, fmt.Errorf("%s: %s", path, err)
	}

	conf := make(HadoopConf, len(pList.Property))
	for _, prop := range pList.Property {
		conf[prop.Name] = prop.Value
	}

	return conf, nil
}

// Namenodes returns the namenode hosts for the default filesystem. The
// returned slice will be sorted and deduped.
//
// The filesystem is determined by fs.defaultFS (or the deprecated
// fs.default.name). If it names a nameservice declared in dfs.nameservices,
// the namenodes backing that nameservice are returned, as resolved by
// NamenodesForNameservice; namenodes belonging to other nameservices in the
// same federated configuration are never included. If the property points
// directly at a namenode address, that address is returned. If no default
// filesystem is configured, the address in dfs.namenode.rpc-address is
// returned when present.
//
// If no namenode addresses can be found, Namenodes returns a nil slice.
func (conf HadoopConf) Namenodes() []string {
	fs := conf["fs.defaultFS"]
	if fs == "" {
		fs = conf["fs.default.name"]
	}

	if fs != "" {
		if u, err := url.Parse(fs); err == nil && u.Host != "" {
			for _, ns := range conf.nameservices() {
				if ns == u.Host {
					// u.Host is a nameservice, not a namenode; do not fall
					// back to returning it as an address.
					return conf.NamenodesForNameservice(ns)
				}
			}

			return []string{u.Host}
		}
	}

	if nn, ok := conf["dfs.namenode.rpc-address"]; ok && nn != "" {
		return []string{nn}
	}

	return nil
}

// NamenodesForNameservice returns the namenode hosts backing the given
// nameservice, which must be declared in dfs.nameservices. The returned slice
// will be sorted and deduped.
//
// HA nameservices list their namenodes in dfs.ha.namenodes.<ns>, with an
// address for each in dfs.namenode.rpc-address.<ns>.<nnid>. Non-HA federated
// nameservices have a single address in dfs.namenode.rpc-address.<ns>.
//
// If the nameservice is not declared or has no addresses, it returns a nil
// slice.
func (conf HadoopConf) NamenodesForNameservice(ns string) []string {
	found := false
	for _, configured := range conf.nameservices() {
		if configured == ns {
			found = true
			break
		}
	}

	if !found {
		return nil
	}

	var nns []string
	if nnids, ok := conf["dfs.ha.namenodes."+ns]; ok {
		for _, nnid := range strings.Split(nnids, ",") {
			addr, ok := conf["dfs.namenode.rpc-address."+ns+"."+strings.TrimSpace(nnid)]
			if ok && addr != "" {
				nns = append(nns, addr)
			}
		}
	} else if addr, ok := conf["dfs.namenode.rpc-address."+ns]; ok && addr != "" {
		nns = append(nns, addr)
	}

	return dedupeSorted(nns)
}

// nameservices returns the nameservices declared in dfs.nameservices.
func (conf HadoopConf) nameservices() []string {
	var nss []string
	for _, ns := range strings.Split(conf["dfs.nameservices"], ",") {
		if ns = strings.TrimSpace(ns); ns != "" {
			nss = append(nss, ns)
		}
	}

	return nss
}

// dedupeSorted returns the sorted, deduped, non-empty values in addrs, or nil
// if there are none.
func dedupeSorted(addrs []string) []string {
	seen := make(map[string]bool, len(addrs))
	unique := make([]string, 0, len(addrs))

	for _, addr := range addrs {
		if addr == "" || seen[addr] {
			continue
		}

		seen[addr] = true
		unique = append(unique, addr)
	}

	if len(unique) == 0 {
		return nil
	}

	sort.Strings(unique)
	return unique
}
