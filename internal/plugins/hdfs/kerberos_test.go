package hdfsplugin

import (
	"testing"
)

func TestKerberosConfigValidationAndSPN(t *testing.T) {
	// Disabled Kerberos passes validation.
	if err := (kerberosConfig{Enabled: false}).validate(); err != nil {
		t.Fatalf("disabled kerberos failed: %v", err)
	}

	// Enabled without keytab or ccache fails fast.
	t.Setenv("KRB5CCNAME", "")
	if err := (kerberosConfig{Enabled: true}).validate(); err == nil {
		t.Fatal("expected error when kerberos enabled without keytab or ccache")
	}

	// Keytab without principal fails fast.
	if err := (kerberosConfig{Enabled: true, KeytabPath: "/tmp/a.keytab"}).validate(); err == nil {
		t.Fatal("expected error when keytab set without principal")
	}

	// Keytab + principal passes validation.
	if err := (kerberosConfig{Enabled: true, KeytabPath: "/tmp/a.keytab", Principal: "hdfs@EXAMPLE.COM"}).validate(); err != nil {
		t.Fatalf("valid kerberos config failed: %v", err)
	}

	// Principal splitting.
	u, realm, err := splitPrincipal("etl/host1@CORP.LOCAL", "")
	if err != nil || u != "etl/host1" || realm != "CORP.LOCAL" {
		t.Fatalf("splitPrincipal = (%q, %q, %v)", u, realm, err)
	}
	u2, realm2, err := splitPrincipal("etl", "DEFAULT.REALM")
	if err != nil || u2 != "etl" || realm2 != "DEFAULT.REALM" {
		t.Fatalf("splitPrincipal default realm = (%q, %q, %v)", u2, realm2, err)
	}

	// Service principal extraction strips @REALM for wgzhao/hdfs.
	if spn := resolveServicePrincipal("", map[string]string{"dfs.namenode.kerberos.principal": "nn/_HOST@EXAMPLE.COM"}); spn != "nn/_HOST" {
		t.Fatalf("resolveServicePrincipal = %q, want nn/_HOST", spn)
	}
	if spn := resolveServicePrincipal("", nil); spn != "nn/_HOST" {
		t.Fatalf("default SPN = %q, want nn/_HOST", spn)
	}
}
