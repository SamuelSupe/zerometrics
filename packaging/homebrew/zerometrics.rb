# typed: false
# frozen_string_literal: true

class Zerometrics < Formula
  desc "High-performance Prometheus & OTLP TSDB and ZeroAgent collector with io_uring"
  homepage "https://github.com/SamuelSupe/zerometrics"
  version "0.8.1"
  license "Apache-2.0"

  on_linux do
    if Hardware::CPU.arm? && Hardware::CPU.is_64_bit?
      url "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zerometrics-0.8.1-linux-aarch64.tar.gz"
      sha256 "5a9cd2c5bc3ff4139fb8df86d286aabd79015bf6c52a3b8927b4d42d56ddba5e"
    elsif Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zerometrics-0.8.1-linux-x86_64.tar.gz"
      sha256 "002711a1468328b6d32216745002c70f360afc49eaa262c3f1085b8d3e3cbf48"
    end
  end

  def install
    %w[zerometrics zm-storage zm-insert zm-select zm-ops zeroagent zmmigrate].each do |binary|
      bin.install binary if File.exist?(binary)
    end

    if File.exist?("packaging/systemd/zerometrics.yaml")
      (etc/"zerometrics").install "packaging/systemd/zerometrics.yaml" => "zerometrics.yaml.example"
    end

    if File.exist?("packaging/systemd/zeroagent.yaml")
      (etc/"zeroagent").install "packaging/systemd/zeroagent.yaml" => "zeroagent.yaml.example"
    end

    pkgshare.install "examples" if Dir.exist?("examples")
    pkgshare.install "docs" if Dir.exist?("docs")
    pkgshare.install "packaging" if Dir.exist?("packaging")
    doc.install "README.md" if File.exist?("README.md")
    doc.install "LICENSE" if File.exist?("LICENSE")
  end

  def caveats
    <<~EOS
      ZeroMetrics binaries installed:
        zerometrics, zm-storage, zm-insert, zm-select, zm-ops, zeroagent, zmmigrate

      Example configuration:
        #{etc}/zerometrics/zerometrics.yaml.example
        #{etc}/zeroagent/zeroagent.yaml.example
        #{pkgshare}/examples/

      For native Linux io_uring I/O, ensure memlock ulimit is unlimited
      (LimitMEMLOCK=infinity under systemd).
    EOS
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/zerometrics --version")
    assert_match version.to_s, shell_output("#{bin}/zm-storage --version")
    assert_match version.to_s, shell_output("#{bin}/zm-insert --version")
    assert_match version.to_s, shell_output("#{bin}/zm-select --version")
    assert_match version.to_s, shell_output("#{bin}/zm-ops --version")
    assert_match version.to_s, shell_output("#{bin}/zeroagent --version")
    system "#{bin}/zmmigrate", "export", "-help"
  end
end
