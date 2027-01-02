Name:           zeroagent
Version:        0.8.2
Release:        1%{?dist}
Summary:        Lightweight high-performance Prometheus & OTLP metric collector for ZeroMetrics
License:        Apache-2.0
URL:            https://github.com/SamuelSupe/zerometrics
Source0:        zeroagent-%{version}-linux-%{_arch}.tar.gz

BuildArch:      x86_64 aarch64
Requires(pre):  shadow-utils
Requires(post): systemd
Requires(preun): systemd
Requires(postun): systemd

%description
ZeroAgent is a lightweight, high-throughput Prometheus, OTLP, and multi-protocol
metric collector for ZeroMetrics. It provides drop-in prometheus.yml scraping
with 6 service discoveries, consistent-hash cluster scrape sharding, 3-stage
relabeling with live /relabel-debug, edge stream aggregation and deduplication,
ZMSPOOL1 io_uring persistent disk spooling, and Remote Write v1/v2 (Zstd/Snappy)
fanout.

This package installs cleanly alongside `zerometrics` with zero file collisions.

%prep
%setup -q -n zeroagent-%{version}-linux-%{_arch}

%install
rm -rf %{buildroot}
install -d -m 0755 %{buildroot}%{_bindir}
install -d -m 0755 %{buildroot}%{_unitdir}
install -d -m 0750 %{buildroot}%{_sysconfdir}/zeroagent
install -d -m 0755 %{buildroot}%{_sysconfdir}/default
install -d -m 0750 %{buildroot}%{_sharedstatedir}/zeroagent
install -d -m 0750 %{buildroot}%{_sharedstatedir}/zeroagent/spool
install -d -m 0755 %{buildroot}%{_docdir}/%{name}

install -m 0755 zeroagent %{buildroot}%{_bindir}/zeroagent
install -m 0644 packaging/systemd/zeroagent.service %{buildroot}%{_unitdir}/zeroagent.service
install -m 0640 packaging/systemd/zeroagent.yaml %{buildroot}%{_sysconfdir}/zeroagent/zeroagent.yaml
install -m 0644 packaging/systemd/zeroagent.env %{buildroot}%{_sysconfdir}/default/zeroagent

cp -a BUILD.json third-party %{buildroot}%{_docdir}/%{name}/
if [ -f LICENSE ]; then
    install -m 0644 LICENSE %{buildroot}%{_docdir}/%{name}/LICENSE
fi
if [ -f docs/zeroagent.md ]; then
    install -m 0644 docs/zeroagent.md %{buildroot}%{_docdir}/%{name}/zeroagent.md
fi
if [ -f docs/en/zeroagent.md ]; then
    install -m 0644 docs/en/zeroagent.md %{buildroot}%{_docdir}/%{name}/zeroagent-en.md
fi

%pre
getent group zerometrics >/dev/null 2>&1 || groupadd --system zerometrics
getent passwd zerometrics >/dev/null 2>&1 || \
    useradd --system --gid zerometrics --home-dir /var/lib/zeroagent \
        --no-create-home --shell /sbin/nologin --comment "ZeroMetrics daemon" zerometrics
exit 0

%post
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zeroagent
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zeroagent/spool
install -d -m 0750 -o root -g zerometrics /etc/zeroagent
if [ -f /etc/zeroagent/zeroagent.yaml ]; then
    chown root:zerometrics /etc/zeroagent/zeroagent.yaml
    chmod 0640 /etc/zeroagent/zeroagent.yaml
fi
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0

%preun
if [ "$1" -eq 0 ]; then
    if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        systemctl stop zeroagent.service >/dev/null 2>&1 || true
        systemctl disable zeroagent.service >/dev/null 2>&1 || true
    fi
fi
exit 0

%postun
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0

%files
%defattr(-,root,root,-)
%{_bindir}/zeroagent
%{_unitdir}/zeroagent.service
%dir %attr(0750,root,zerometrics) %{_sysconfdir}/zeroagent
%dir %attr(0750,zerometrics,zerometrics) %{_sharedstatedir}/zeroagent
%dir %attr(0750,zerometrics,zerometrics) %{_sharedstatedir}/zeroagent/spool
%config(noreplace) %attr(0640,root,zerometrics) %{_sysconfdir}/zeroagent/zeroagent.yaml
%config(noreplace) %attr(0644,root,root) %{_sysconfdir}/default/zeroagent
%doc %{_docdir}/%{name}

%changelog
* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.2-1
- Release ZeroAgent 0.8.2 wiring verified Zerolang ASCII, find_delim4, and parse_u64_digits SIMD leaves across ingestion parsers with short-token FFI fast paths.

* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.1-1
- Release ZeroAgent 0.8.1 with P0-A1..P2-A9 performance and memory optimizations, tighter Remote Write pass-through parity/coalescing, and SplitMix64 quantile reservoir RNG.

* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.0-1
- Initial standalone ZeroAgent 0.8.0 RPM package with ZMSPOOL1 io_uring spool, 6 SDs, 6 push protocols, and Remote Write v2/Zstd.
