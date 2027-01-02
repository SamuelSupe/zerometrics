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
      # Updated by Stage 2 after building final v0.8.1 release tarballs
      sha256 "0000000000000000000000000000000000000000000000000000000000000000"
    elsif Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zerometrics-0.8.1-linux-x86_64.tar.gz"
      # Updated by Stage 2 after building final v0.8.1 release tarballs
      sha256 "0000000000000000000000000000000000000000000000000000000000000000"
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
