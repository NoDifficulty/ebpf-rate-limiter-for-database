package ebpf

import (
	"fmt"
	"sync"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/cilium/ebpf/rlimit"
)

// EBPFManager manages eBPF programs and maps
type EBPFManager struct {
	// eBPF program collection
	programs map[string]*ebpf.Program

	// eBPF Maps
	connectionMap *ebpf.Map
	configMap     *ebpf.Map
	statsMap      *ebpf.Map

	// Link management
	links []link.Link

	// Synchronization
	mu sync.RWMutex

	// Program specs for loading
	programSpecs map[string]*ebpf.ProgramSpec
	mapSpecs     map[string]*ebpf.MapSpec
}

// NewEBPFManager creates a new eBPF manager
func NewEBPFManager() *EBPFManager {
	return &EBPFManager{
		programs:     make(map[string]*ebpf.Program),
		programSpecs: make(map[string]*ebpf.ProgramSpec),
		mapSpecs:     make(map[string]*ebpf.MapSpec),
		links:        make([]link.Link, 0),
	}
}

// LoadPrograms loads eBPF programs from object files
func (m *EBPFManager) LoadPrograms(objectFiles map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Remove memory limit for eBPF
	if err := rlimit.RemoveMemlock(); err != nil {
		return fmt.Errorf("failed to remove memory limit: %w", err)
	}

	for name, objectFile := range objectFiles {
		spec, err := ebpf.LoadCollectionSpec(objectFile)
		if err != nil {
			return fmt.Errorf("failed to load collection spec for %s: %w", name, err)
		}

		coll, err := ebpf.NewCollection(spec)
		if err != nil {
			return fmt.Errorf("failed to create collection for %s: %w", name, err)
		}

		// Store programs
		for progName, prog := range coll.Programs {
			m.programs[progName] = prog
		}

		// Store maps
		for mapName, mapObj := range coll.Maps {
			switch mapName {
			case "connection_map":
				m.connectionMap = mapObj
			case "config_map":
				m.configMap = mapObj
			case "stats_map":
				m.statsMap = mapObj
			}
		}
	}

	return nil
}

// AttachProgram attaches an eBPF program to a network interface
func (m *EBPFManager) AttachProgram(programName, interfaceName string, programType string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	prog, exists := m.programs[programName]
	if !exists {
		return fmt.Errorf("program %s not found", programName)
	}

	var l link.Link
	var err error

	switch programType {
	case "xdp":
		l, err = link.AttachXDP(link.XDPOptions{
			Program:   prog,
			Interface: interfaceName,
		})
	case "tc":
		// TC program attachment would go here
		return fmt.Errorf("TC attachment not implemented yet")
	case "socket":
		// Socket filter attachment would go here
		return fmt.Errorf("socket filter attachment not implemented yet")
	default:
		return fmt.Errorf("unsupported program type: %s", programType)
	}

	if err != nil {
		return fmt.Errorf("failed to attach program %s: %w", programName, err)
	}

	m.links = append(m.links, l)
	return nil
}

// UpdateConfig updates configuration in eBPF maps
func (m *EBPFManager) UpdateConfig(config interface{}) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.configMap == nil {
		return fmt.Errorf("config map not available")
	}

	// Convert config to bytes and update map
	// Implementation depends on specific config structure
	return nil
}

// GetStats retrieves statistics from eBPF maps
func (m *EBPFManager) GetStats() (map[string]interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.statsMap == nil {
		return nil, fmt.Errorf("stats map not available")
	}

	stats := make(map[string]interface{})
	
	// Iterate through stats map and collect data
	// Implementation depends on specific stats structure
	
	return stats, nil
}

// GetConnectionMap returns the connection tracking map
func (m *EBPFManager) GetConnectionMap() *ebpf.Map {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.connectionMap
}

// GetConfigMap returns the configuration map
func (m *EBPFManager) GetConfigMap() *ebpf.Map {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.configMap
}

// GetStatsMap returns the statistics map
func (m *EBPFManager) GetStatsMap() *ebpf.Map {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.statsMap
}

// Close cleans up all eBPF resources
func (m *EBPFManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Detach all links
	for _, l := range m.links {
		if err := l.Close(); err != nil {
			return fmt.Errorf("failed to close link: %w", err)
		}
	}

	// Close all programs
	for _, prog := range m.programs {
		if err := prog.Close(); err != nil {
			return fmt.Errorf("failed to close program: %w", err)
		}
	}

	// Close all maps
	if m.connectionMap != nil {
		if err := m.connectionMap.Close(); err != nil {
			return fmt.Errorf("failed to close connection map: %w", err)
		}
	}

	if m.configMap != nil {
		if err := m.configMap.Close(); err != nil {
			return fmt.Errorf("failed to close config map: %w", err)
		}
	}

	if m.statsMap != nil {
		if err := m.statsMap.Close(); err != nil {
			return fmt.Errorf("failed to close stats map: %w", err)
		}
	}

	return nil
}

// IsLoaded checks if eBPF programs are loaded
func (m *EBPFManager) IsLoaded() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.programs) > 0
}

// GetProgramNames returns the names of loaded programs
func (m *EBPFManager) GetProgramNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.programs))
	for name := range m.programs {
		names = append(names, name)
	}
	return names
}