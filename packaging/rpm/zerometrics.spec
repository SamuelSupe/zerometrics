Name:           zerometrics
Version:        0.8.2
Release:        1%{?dist}
Summary:        High-performance Prometheus & OTLP time-series database
License:        Apache-2.0
URL:            https://github.com/SamuelSupe/zerometrics
Source0:        zerometrics-%{version}-linux-%{_arch}.tar.gz

BuildArch:      x86_64 aarch64
Requires(pre):  shadow-utils
Requires(post): systemd
Requires(preun): systemd
Requires(postun): systemd

%description
ZeroMetrics is a standalone and shared-nothing clustered Prometheus & OTLP
time-series database featuring native Linux io_uring storage I/O, statically
verified Zerolang SIMD kernels, pure-Rust PromQL execution, and multi-tenant
cold/hot tiering.

This package installs the standalone server (zerometrics), dedicated cluster
role binaries (zm-storage, zm-insert, zm-select, zm-ops), the migration tool
(zmmigrate), hardened systemd units, and default production configuration.

%prep
%setup -q -n zerometrics-%{version}-linux-%{_arch}

%install
rm -rf %{buildroot}
install -d -m 0755 %{buildroot}%{_bindir}
install -d -m 0755 %{buildroot}%{_unitdir}
install -d -m 0755 %{buildroot}%{_sysconfdir}/zerometrics
install -d -m 0755 %{buildroot}%{_sysconfdir}/default
install -d -m 0755 %{buildroot}%{_docdir}/%{name}

for bin in zerometrics zm-storage zm-insert zm-select zm-ops zmmigrate; do
    if [ -f "${bin}" ]; then
        install -m 0755 "${bin}" "%{buildroot}%{_bindir}/${bin}"
    fi
done

install -m 0644 packaging/systemd/zerometrics.service %{buildroot}%{_unitdir}/zerometrics.service
install -m 0644 packaging/systemd/zerometrics-storage.service %{buildroot}%{_unitdir}/zerometrics-storage.service
install -m 0644 packaging/systemd/zerometrics-insert.service %{buildroot}%{_unitdir}/zerometrics-insert.service
install -m 0644 packaging/systemd/zerometrics-select.service %{buildroot}%{_unitdir}/zerometrics-select.service

install -m 0640 packaging/systemd/zerometrics.yaml %{buildroot}%{_sysconfdir}/zerometrics/zerometrics.yaml
install -m 0644 packaging/systemd/zerometrics.env %{buildroot}%{_sysconfdir}/default/zerometrics

cp -a README.md BUILD.json examples docs third-party %{buildroot}%{_docdir}/%{name}/
if [ -f LICENSE ]; then
    install -m 0644 LICENSE %{buildroot}%{_docdir}/%{name}/LICENSE
fi

%pre
getent group zerometrics >/dev/null 2>&1 || groupadd --system zerometrics
getent passwd zerometrics >/dev/null 2>&1 || \
    useradd --system --gid zerometrics --home-dir /var/lib/zerometrics \
        --no-create-home --shell /sbin/nologin --comment "ZeroMetrics daemon" zerometrics
exit 0

%post
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zerometrics
install -d -m 0750 -o zerometrics -g zerometrics /var/lib/zerometrics/state
install -d -m 0750 -o zerometrics -g zerometrics /var/log/zerometrics
install -d -m 0750 -o root -g zerometrics /etc/zerometrics
install -d -m 0750 -o root -g zerometrics /etc/zerometrics/auth
if [ -f /etc/zerometrics/zerometrics.yaml ]; then
    chown root:zerometrics /etc/zerometrics/zerometrics.yaml
    chmod 0640 /etc/zerometrics/zerometrics.yaml
fi
if [ ! -f /etc/zerometrics/auth/issuer.key ]; then
    umask 027
    dd if=/dev/urandom of=/etc/zerometrics/auth/issuer.key bs=32 count=1 2>/dev/null
    chown root:zerometrics /etc/zerometrics/auth/issuer.key
    chmod 0640 /etc/zerometrics/auth/issuer.key
fi
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
exit 0

%preun
if [ "$1" -eq 0 ]; then
    if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        for svc in zerometrics zerometrics-storage zerometrics-insert zerometrics-select; do
            systemctl stop "${svc}.service" >/dev/null 2>&1 || true
            systemctl disable "${svc}.service" >/dev/null 2>&1 || true
        done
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
%{_bindir}/zerometrics
%{_bindir}/zm-storage
%{_bindir}/zm-insert
%{_bindir}/zm-select
%{_bindir}/zm-ops
%{_bindir}/zmmigrate
%{_unitdir}/zerometrics.service
%{_unitdir}/zerometrics-storage.service
%{_unitdir}/zerometrics-insert.service
%{_unitdir}/zerometrics-select.service
%config(noreplace) %attr(0640,root,zerometrics) %{_sysconfdir}/zerometrics/zerometrics.yaml
%config(noreplace) %attr(0644,root,root) %{_sysconfdir}/default/zerometrics
%doc %{_docdir}/%{name}

%changelog
* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.2-1
- Release ZeroMetrics 0.8.2 with 12 verified dual-arch Zerolang SIMD leaves wired across MIN2 byte-plane transpose, SCALED_DOD codecs, PromQL dense SoA extrema/Welford/binop/hist_combine_kahan evaluation, and ZeroAgent 0.8.2 parser fast paths.

* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.1-1
- Release ZeroMetrics 0.8.1 with streaming PromQL wave refund, parallel histogram/topk/join/label_replace evaluation, storage and catalog optimizations, Blocks singleflight deadlock fixes, adaptive Wave-1 topk sizing, and ZeroAgent 0.8.1 performance and parity improvements.

* Sat Jan 02 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.8.0-1
- Release ZeroMetrics 0.8.0 with MIN2 compaction upgrade, embedded Web UI, exemplars, cardinality limiter, OIDC/RBAC, ambient cloud IAM, online auto-resharding, and companion ZeroAgent 0.8.0 packaging.

* Fri Jan 01 2027 ZeroMetrics Maintainers <maintainers@zerometrics.dev> - 0.7.0-1
- Release ZeroMetrics 0.7.0 with native Linux io_uring, dedicated cluster binaries, and hardened systemd packaging.
