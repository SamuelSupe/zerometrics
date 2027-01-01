# typed: false
# frozen_string_literal: true

class Zerometrics < Formula
  desc "High-performance Prometheus & OTLP time-series database with io_uring and Zerolang kernels"
  homepage "https://github.com/SamuelSupe/zerometrics"
  version "0.7.0"
  license "Apache-2.0"

  on_linux do
    if Hardware::CPU.arm? && Hardware::CPU.is_64_bit?
      url "https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0/zerometrics-0.7.0-linux-aarch64.tar.gz"
      # Updated automatically from SHA256SUMS upon v0.7.0 release publication
      sha256 :no_check
    elsif Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0/zerometrics-0.7.0-linux-x86_64.tar.gz"
      # Updated automatically from SHA256SUMS upon v0.7.0 release publication
      sha256 :no_check
    end
  end

  def install
    %w[zerometrics zm-storage zm-insert zm-select zm-ops zmmigrate].each do |binary|
      bin.install binary if File.exist?(binary)
    end

    if File.exist?("packaging/systemd/zerometrics.yaml")
      (etc/"zerometrics").install "packaging/systemd/zerometrics.yaml" => "zerometrics.yaml.example"
    end

    pkgshare.install "examples" if Dir.exist?("examples")
    pkgshare.install "docs" if Dir.exist?("docs")
    pkgshare.install "packaging" if Dir.exist?("packaging")
    doc.install "README.md" if File.exist?("README.md")
  end

  def caveats
    <<~EOS
      ZeroMetrics binaries installed:
        zerometrics, zm-storage, zm-insert, zm-select, zm-ops, zmmigrate

      Example configuration:
        #{etc}/zerometrics/zerometrics.yaml.example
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
    system "#{bin}/zmmigrate", "export", "-help"
  end
end
