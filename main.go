package main

import (
	"flag"
	"fmt"
	"log"
	"mockup-gallery/internal/llm"
	"mockup-gallery/internal/orchestrator"
	"mockup-gallery/internal/server"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
)

func main() {
	port := flag.String("port", "8085", "Server port")
	outputDir := flag.String("output", "", "Directory for output files")
	useMock := flag.Bool("mock", false, "Use mock providers for testing")

	flag.Parse()

	// Ensure absolute output path
	home, _ := os.UserHomeDir()
	defaultOutputDir := filepath.Join(home, "AI/mockup-gallery/output")
	finalOutputDir := *outputDir
	if finalOutputDir == "" {
		finalOutputDir = defaultOutputDir
	}
	absOutputDir, _ := filepath.Abs(finalOutputDir)

	// Initialize LLM Client
	providers := []llm.Provider{}
	if *useMock {
		providers = append(providers, llm.NewMockProvider("A"), llm.NewMockProvider("B"), llm.NewMockProvider("C"))
	} else {
		if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
			providers = append(providers, llm.NewAnthropicProvider(key, ""))
		}
		if key := os.Getenv("GOOGLE_API_KEY"); key != "" {
			providers = append(providers, llm.NewGeminiProvider(key, ""))
		}
		if key := os.Getenv("OPENAI_API_KEY"); key != "" {
			providers = append(providers, llm.NewOpenAIProvider("", key, "gpt-4o", false))
		}
	}

	if len(providers) < 2 {
		log.Println("WARNING: Fewer than 2 LLM providers found. Quorum validation will be limited.")
	}

	client := llm.NewClient(providers...)
	orch := orchestrator.NewOrchestrator(client)

	runServer(*port, absOutputDir, orch)
}

func runServer(portStr string, outputDir string, orch *orchestrator.Orchestrator) {
	os.MkdirAll(outputDir, 0755)
	srv := server.NewServer(outputDir, orch)

	killProcessOnPort(portStr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := srv.Start(portStr); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	log.Printf("Gishur Ny Web Factory active on http://localhost:%s. Press Ctrl+C to stop.", portStr)
	<-stop
	log.Println("Shutting down gallery server...")
}

func killProcessOnPort(port string) {
	cmd := exec.Command("sh", "-c", fmt.Sprintf("lsof -ti :%s | xargs kill -9", port))
	cmd.Run()
}
