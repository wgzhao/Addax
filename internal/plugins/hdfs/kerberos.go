package hdfsplugin

import (
	"fmt"
	"os"
	"strings"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/credentials"
	"github.com/jcmturner/gokrb5/v8/keytab"
)

// kerberosConfig mirrors Java Addax's HDFS Kerberos parameters.
type kerberosConfig struct {
	Enabled          bool
	KeytabPath       string
	Principal        string
	Krb5ConfPath     string
	ServicePrincipal string
	CCachePath       string
}

func (k kerberosConfig) validate() error {
	if !k.Enabled {
		return nil
	}
	if strings.TrimSpace(k.KeytabPath) == "" && strings.TrimSpace(k.CCachePath) == "" && os.Getenv("KRB5CCNAME") == "" {
		return fmt.Errorf("kerberos enabled but neither kerberosKeytabFilePath nor KRB5CCNAME/kerberosCCachePath is provided")
	}
	if strings.TrimSpace(k.KeytabPath) != "" && strings.TrimSpace(k.Principal) == "" {
		return fmt.Errorf("kerberosPrincipal is required when kerberosKeytabFilePath is set")
	}
	return nil
}

func (k kerberosConfig) buildClient() (*krbclient.Client, error) {
	if err := k.validate(); err != nil {
		return nil, err
	}
	krb5Path := strings.TrimSpace(k.Krb5ConfPath)
	if krb5Path == "" {
		krb5Path = os.Getenv("KRB5_CONFIG")
	}
	if krb5Path == "" {
		krb5Path = "/etc/krb5.conf"
	}
	cfg, err := krbconfig.Load(krb5Path)
	if err != nil {
		return nil, fmt.Errorf("load krb5.conf %q: %w", krb5Path, err)
	}

	if ktPath := strings.TrimSpace(k.KeytabPath); ktPath != "" {
		kt, err := keytab.Load(ktPath)
		if err != nil {
			return nil, fmt.Errorf("load kerberos keytab %q: %w", ktPath, err)
		}
		user, realm, err := splitPrincipal(k.Principal, cfg.LibDefaults.DefaultRealm)
		if err != nil {
			return nil, err
		}
		cl := krbclient.NewWithKeytab(user, realm, kt, cfg, krbclient.DisablePAFXFAST(true))
		if err := cl.Login(); err != nil {
			cl.Destroy()
			return nil, fmt.Errorf("kerberos keytab login (%s@%s): %w", user, realm, err)
		}
		return cl, nil
	}

	ccPath := strings.TrimSpace(k.CCachePath)
	if ccPath == "" {
		ccPath = strings.TrimPrefix(os.Getenv("KRB5CCNAME"), "FILE:")
	}
	ccache, err := credentials.LoadCCache(ccPath)
	if err != nil {
		return nil, fmt.Errorf("load kerberos ccache %q: %w", ccPath, err)
	}
	cl, err := krbclient.NewFromCCache(ccache, cfg)
	if err != nil {
		return nil, fmt.Errorf("init kerberos client from ccache: %w", err)
	}
	return cl, nil
}

func splitPrincipal(principal, defaultRealm string) (string, string, error) {
	p := strings.TrimSpace(principal)
	if p == "" {
		return "", "", fmt.Errorf("empty kerberos principal")
	}
	if user, realm, ok := strings.Cut(p, "@"); ok {
		if user == "" || realm == "" {
			return "", "", fmt.Errorf("invalid kerberos principal %q", principal)
		}
		return user, realm, nil
	}
	if defaultRealm == "" {
		return "", "", fmt.Errorf("kerberos principal %q missing @REALM and krb5.conf has no default_realm", principal)
	}
	return p, defaultRealm, nil
}

func resolveServicePrincipal(explicit string, props map[string]string) string {
	spn := strings.TrimSpace(explicit)
	if spn == "" {
		spn = strings.TrimSpace(props["dfs.namenode.kerberos.principal"])
	}
	if spn == "" {
		return "nn/_HOST"
	}
	// wgzhao/hdfs expects "<SERVICE>/<FQDN>" without "@REALM".
	if before, _, ok := strings.Cut(spn, "@"); ok {
		return before
	}
	return spn
}
