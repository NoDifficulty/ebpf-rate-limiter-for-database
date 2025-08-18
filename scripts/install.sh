#!/bin/bash
#
# eBPF Database Rate Limiter Installation Script
# Automated installation for Linux systems
#

set -e

# Configuration
GITHUB_REPO="ebpf-ratelimit/db-limiter"
INSTALL_DIR="/usr/local/bin"
CONFIG_DIR="/etc/db-limiter"
DATA_DIR="/var/lib/db-limiter"
LOG_DIR="/var/log/db-limiter"
SYSTEMD_DIR="/etc/systemd/system"
SERVICE_USER="db-limiter"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_debug() {
    if [[ "${DEBUG:-}" == "1" ]]; then
        echo -e "${BLUE}[DEBUG]${NC} $1"
    fi
}

# Check if running as root
check_root() {
    if [[ $EUID -ne 0 ]]; then
        log_error "This script must be run as root (use sudo)"
        exit 1
    fi
}

# Detect Linux distribution
detect_os() {
    if [[ -f /etc/os-release ]]; then
        . /etc/os-release
        OS=$ID
        VER=$VERSION_ID
    else
        log_error "Cannot detect Linux distribution"
        exit 1
    fi
    
    log_info "Detected OS: $OS $VER"
}

# Check system requirements
check_requirements() {
    log_info "Checking system requirements..."
    
    # Check kernel version
    KERNEL_VERSION=$(uname -r)
    KERNEL_MAJOR=$(echo $KERNEL_VERSION | cut -d. -f1)
    KERNEL_MINOR=$(echo $KERNEL_VERSION | cut -d. -f2)
    
    if [[ $KERNEL_MAJOR -lt 4 ]] || [[ $KERNEL_MAJOR -eq 4 && $KERNEL_MINOR -lt 18 ]]; then
        log_error "Kernel version $KERNEL_VERSION is not supported. Minimum required: 4.18"
        exit 1
    fi
    
    log_info "Kernel version: $KERNEL_VERSION ✓"
    
    # Check eBPF support
    if ! grep -q CONFIG_BPF=y /boot/config-$(uname -r) 2>/dev/null; then
        log_warn "eBPF support might not be available in kernel"
    else
        log_info "eBPF support detected ✓"
    fi
    
    # Check architecture
    ARCH=$(uname -m)
    if [[ "$ARCH" != "x86_64" && "$ARCH" != "aarch64" ]]; then
        log_error "Unsupported architecture: $ARCH"
        exit 1
    fi
    
    log_info "Architecture: $ARCH ✓"
}

# Install system dependencies
install_dependencies() {
    log_info "Installing system dependencies..."
    
    case $OS in
        ubuntu|debian)
            apt-get update
            apt-get install -y \
                curl \
                wget \
                tar \
                systemd \
                libbpf0 \
                ca-certificates \
                linux-headers-$(uname -r) \
                || log_warn "Some packages might not be available"
            ;;
        centos|rhel|rocky|almalinux)
            yum install -y \
                curl \
                wget \
                tar \
                systemd \
                kernel-headers \
                ca-certificates \
                || log_warn "Some packages might not be available"
            ;;
        fedora)
            dnf install -y \
                curl \
                wget \
                tar \
                systemd \
                libbpf \
                kernel-devel \
                ca-certificates \
                || log_warn "Some packages might not be available"
            ;;
        *)
            log_warn "Unknown distribution: $OS. Continuing anyway..."
            ;;
    esac
}

# Get latest release version
get_latest_version() {
    log_info "Fetching latest release version..."
    
    if command -v curl >/dev/null 2>&1; then
        VERSION=$(curl -s "https://api.github.com/repos/$GITHUB_REPO/releases/latest" | grep '"tag_name"' | cut -d'"' -f4)
    elif command -v wget >/dev/null 2>&1; then
        VERSION=$(wget -qO- "https://api.github.com/repos/$GITHUB_REPO/releases/latest" | grep '"tag_name"' | cut -d'"' -f4)
    else
        log_error "Neither curl nor wget is available"
        exit 1
    fi
    
    if [[ -z "$VERSION" ]]; then
        log_error "Failed to fetch latest version"
        exit 1
    fi
    
    log_info "Latest version: $VERSION"
}

# Download and install binaries
download_and_install() {
    local tmp_dir=$(mktemp -d)
    local download_url="https://github.com/$GITHUB_REPO/releases/download/$VERSION/ebpf-ratelimit-$VERSION-linux-$([[ "$ARCH" == "x86_64" ]] && echo "amd64" || echo "arm64").tar.gz"
    
    log_info "Downloading from: $download_url"
    
    cd "$tmp_dir"
    
    if command -v curl >/dev/null 2>&1; then
        curl -L -o "ebpf-ratelimit.tar.gz" "$download_url"
    else
        wget -O "ebpf-ratelimit.tar.gz" "$download_url"
    fi
    
    if [[ ! -f "ebpf-ratelimit.tar.gz" ]]; then
        log_error "Failed to download release package"
        rm -rf "$tmp_dir"
        exit 1
    fi
    
    log_info "Extracting package..."
    tar -xzf "ebpf-ratelimit.tar.gz"
    
    local extract_dir=$(find . -maxdepth 1 -type d -name "ebpf-ratelimit-*" | head -1)
    if [[ -z "$extract_dir" ]]; then
        log_error "Failed to find extracted directory"
        rm -rf "$tmp_dir"
        exit 1
    fi
    
    cd "$extract_dir"
    
    # Install binaries
    log_info "Installing binaries..."
    install -m 755 bin/db-limiter "$INSTALL_DIR/"
    install -m 755 bin/db-limiter-cli "$INSTALL_DIR/"
    
    # Install configuration
    log_info "Installing configuration..."
    mkdir -p "$CONFIG_DIR"
    if [[ -f config/db-limiter.yaml ]]; then
        install -m 640 config/db-limiter.yaml "$CONFIG_DIR/"
    fi
    
    # Install eBPF programs
    if [[ -d ebpf ]]; then
        log_info "Installing eBPF programs..."
        mkdir -p "/usr/share/ebpf-ratelimit"
        cp -r ebpf/* "/usr/share/ebpf-ratelimit/" 2>/dev/null || true
    fi
    
    # Install systemd service
    if [[ -f systemd/db-limiter.service ]]; then
        log_info "Installing systemd service..."
        install -m 644 systemd/db-limiter.service "$SYSTEMD_DIR/"
    fi
    
    # Cleanup
    cd /
    rm -rf "$tmp_dir"
}

# Create system user
create_user() {
    if ! id "$SERVICE_USER" >/dev/null 2>&1; then
        log_info "Creating system user: $SERVICE_USER"
        useradd -r -s /bin/false -d "$DATA_DIR" "$SERVICE_USER"
    else
        log_info "User $SERVICE_USER already exists"
    fi
}

# Create directories and set permissions
setup_directories() {
    log_info "Setting up directories..."
    
    # Create directories
    mkdir -p "$CONFIG_DIR" "$DATA_DIR" "$LOG_DIR" "/usr/share/ebpf-ratelimit"
    
    # Set ownership
    chown root:root "$CONFIG_DIR"
    chown "$SERVICE_USER:$SERVICE_USER" "$DATA_DIR" "$LOG_DIR"
    chown -R root:root "/usr/share/ebpf-ratelimit"
    
    # Set permissions
    chmod 750 "$CONFIG_DIR"
    chmod 750 "$DATA_DIR"
    chmod 750 "$LOG_DIR"
    chmod 755 "/usr/share/ebpf-ratelimit"
    
    if [[ -f "$CONFIG_DIR/db-limiter.yaml" ]]; then
        chown root:"$SERVICE_USER" "$CONFIG_DIR/db-limiter.yaml"
        chmod 640 "$CONFIG_DIR/db-limiter.yaml"
    fi
}

# Setup eBPF filesystem
setup_ebpf() {
    log_info "Setting up eBPF filesystem..."
    
    # Check if bpf filesystem is mounted
    if ! mount | grep -q "bpf on /sys/fs/bpf"; then
        log_info "Mounting eBPF filesystem..."
        mount -t bpf bpf /sys/fs/bpf || log_warn "Failed to mount eBPF filesystem"
    fi
    
    # Create eBPF directory for our application
    mkdir -p /sys/fs/bpf/db-limiter
    chown root:root /sys/fs/bpf/db-limiter
    chmod 755 /sys/fs/bpf/db-limiter
}

# Configure systemd service
configure_systemd() {
    log_info "Configuring systemd service..."
    
    # Reload systemd
    systemctl daemon-reload
    
    # Enable service
    systemctl enable db-limiter
    
    log_info "Service enabled. Use 'systemctl start db-limiter' to start"
}

# Verify installation
verify_installation() {
    log_info "Verifying installation..."
    
    # Check binaries
    if [[ -x "$INSTALL_DIR/db-limiter" ]]; then
        log_info "Main binary installed ✓"
    else
        log_error "Main binary not found"
        return 1
    fi
    
    if [[ -x "$INSTALL_DIR/db-limiter-cli" ]]; then
        log_info "CLI binary installed ✓"
    else
        log_error "CLI binary not found"
        return 1
    fi
    
    # Check configuration
    if [[ -f "$CONFIG_DIR/db-limiter.yaml" ]]; then
        log_info "Configuration file installed ✓"
    else
        log_warn "Configuration file not found"
    fi
    
    # Check systemd service
    if systemctl list-unit-files | grep -q db-limiter.service; then
        log_info "Systemd service installed ✓"
    else
        log_warn "Systemd service not found"
    fi
    
    # Check version
    local installed_version=$("$INSTALL_DIR/db-limiter" --version 2>/dev/null | grep -o 'v[0-9.]*' || echo "unknown")
    log_info "Installed version: $installed_version"
    
    return 0
}

# Show next steps
show_next_steps() {
    log_info "Installation completed successfully!"
    echo ""
    echo "Next steps:"
    echo "1. Configure the service:"
    echo "   sudo vi $CONFIG_DIR/db-limiter.yaml"
    echo ""
    echo "2. Start the service:"
    echo "   sudo systemctl start db-limiter"
    echo ""
    echo "3. Check service status:"
    echo "   sudo systemctl status db-limiter"
    echo ""
    echo "4. View logs:"
    echo "   sudo journalctl -u db-limiter -f"
    echo ""
    echo "5. Check health:"
    echo "   db-limiter-cli health"
    echo ""
    echo "For more information, see the documentation:"
    echo "https://github.com/$GITHUB_REPO"
}

# Main installation function
main() {
    log_info "Starting eBPF Database Rate Limiter installation..."
    
    check_root
    detect_os
    check_requirements
    install_dependencies
    get_latest_version
    download_and_install
    create_user
    setup_directories
    setup_ebpf
    configure_systemd
    
    if verify_installation; then
        show_next_steps
    else
        log_error "Installation verification failed"
        exit 1
    fi
}

# Handle command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --debug)
            DEBUG=1
            shift
            ;;
        --version)
            VERSION="$2"
            shift 2
            ;;
        --help)
            echo "Usage: $0 [options]"
            echo ""
            echo "Options:"
            echo "  --debug      Enable debug output"
            echo "  --version    Install specific version"
            echo "  --help       Show this help message"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Run main installation
main