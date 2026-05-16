package server

import (
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"mockup-gallery/internal/models"
	"mockup-gallery/internal/orchestrator"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
)

type Server struct {
	dataDir string
	orch    *orchestrator.Orchestrator
	clients map[*websocket.Conn]bool
	mu      sync.Mutex
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func NewServer(dataDir string, orch *orchestrator.Orchestrator) *Server {
	return &Server{
		dataDir: dataDir,
		orch:    orch,
		clients: make(map[*websocket.Conn]bool),
	}
}

func (s *Server) Start(port string) error {
	http.HandleFunc("/", s.handleIndex)
	http.HandleFunc("/batch/", s.handleBatch)
	http.HandleFunc("/generate", s.handleGenerate)
	http.HandleFunc("/ws", s.handleWS)
	http.Handle("/output/", http.StripPrefix("/output/", http.FileServer(http.Dir(s.dataDir))))

	fmt.Printf("Gallery server starting on http://localhost:%s\n", port)
	return http.ListenAndServe(":"+port, nil)
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WS upgrade error: %v", err)
		return
	}
	s.mu.Lock()
	s.clients[conn] = true
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.clients, conn)
		s.mu.Unlock()
		conn.Close()
	}()

	// Keep alive
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			break
		}
	}
}

func (s *Server) broadcast(event models.OrchestratorEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, _ := json.Marshal(event)
	for client := range s.clients {
		if err := client.WriteMessage(websocket.TextMessage, data); err != nil {
			log.Printf("WS write error: %v", err)
			client.Close()
			delete(s.clients, client)
		}
	}
}

func (s *Server) handleGenerate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	prompt := r.FormValue("prompt")
	count, _ := strconv.Atoi(r.FormValue("count"))
	criteria := r.FormValue("criteria")

	if prompt == "" || count <= 0 {
		http.Error(w, "Invalid parameters", http.StatusBadRequest)
		return
	}

	events := make(chan models.OrchestratorEvent)
	go func() {
		ctx := context.Background()
		batch, err := s.orch.RunBatch(ctx, prompt, count, []string{criteria}, events)
		if err != nil {
			log.Printf("Generation failed: %v", err)
			return
		}

		// Save results (logic moved from main.go)
		batchDir := filepath.Join(s.dataDir, batch.ID)
		os.MkdirAll(batchDir, 0755)

		for i, res := range batch.Results {
			svgPath := filepath.Join(batchDir, fmt.Sprintf("mockup_%d.svg", i))
			os.WriteFile(svgPath, []byte(res.SVG), 0644)
		}

		batchJSON, _ := json.MarshalIndent(batch, "", "  ")
		os.WriteFile(filepath.Join(batchDir, "batch.json"), batchJSON, 0644)
	}()

	// Stream events to WebSocket
	go func() {
		for event := range events {
			s.broadcast(event)
		}
	}()

	w.WriteHeader(http.StatusAccepted)
	fmt.Fprint(w, "Generation started")
}
func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	batches, err := s.listBatches()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	tmpl := template.Must(template.New("index").Parse(indexHTML))
	tmpl.Execute(w, batches)
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	batchID := strings.TrimPrefix(r.URL.Path, "/batch/")
	batch, err := s.loadBatch(batchID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	tmpl := template.Must(template.New("batch").Parse(batchHTML))
	tmpl.Execute(w, batch)
}

func (s *Server) listBatches() ([]models.BatchRequest, error) {
	files, err := os.ReadDir(s.dataDir)
	if err != nil {
		return nil, err
	}

	var batches []models.BatchRequest
	for _, f := range files {
		if f.IsDir() {
			batch, err := s.loadBatch(f.Name())
			if err == nil {
				batches = append(batches, *batch)
			}
		}
	}
	return batches, nil
}

func (s *Server) loadBatch(id string) (*models.BatchRequest, error) {
	path := filepath.Join(s.dataDir, id, "batch.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var batch models.BatchRequest
	if err := json.Unmarshal(data, &batch); err != nil {
		return nil, err
	}
	return &batch, nil
}

const indexHTML = `
<!DOCTYPE html>
<html>
<head>
    <title>Mockup Factory</title>
    <script src="https://unpkg.com/htmx.org@1.9.10"></script>
    <style>
        @font-face { font-family: 'Cascadia Code NF'; src: local('Cascadia Code NF'); }
        body { font-family: 'Cascadia Code NF', monospace; background: #1e2030; color: #c0caf5; margin: 0; display: flex; height: 100vh; overflow: hidden; }
        
        .main-content { flex: 1; display: flex; flex-direction: column; overflow-y: auto; padding: 2rem; }
        .factory-panel { background: #24283b; padding: 2rem; border-radius: 8px; border: 1px solid #3b4261; margin-bottom: 2rem; }
        
        h1 { color: #89ddff; margin-top: 0; font-size: 2.5rem; }
        .btn { background: #769ff0; color: #1e2030; border: none; padding: 10px 20px; border-radius: 4px; cursor: pointer; font-weight: bold; font-family: inherit; }
        .btn:hover { background: #89ddff; }
        
        .form-group { margin-bottom: 1.5rem; }
        label { display: block; margin-bottom: 0.5rem; color: #769ff0; }
        input, textarea, select { width: 100%; background: #1a1b26; border: 1px solid #3b4261; color: #c0caf5; padding: 10px; border-radius: 4px; font-family: inherit; box-sizing: border-box; }
        
        .live-feed { width: 400px; background: #1a1b26; border-left: 1px solid #3b4261; display: flex; flex-direction: column; }
        .feed-header { background: #3b4261; padding: 10px 20px; color: #89ddff; font-weight: bold; }
        #feed-content { flex: 1; overflow-y: auto; padding: 1rem; font-size: 0.85rem; line-height: 1.4; }
        .evt { margin-bottom: 0.5rem; }
        .evt-SYSTEM { color: #bb9af7; }
        .evt-GENERATION { color: #769ff0; }
        .evt-VALIDATION { color: #9ece6a; }
        .evt-ERROR { color: #f07178; }

        .batch-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 1.5rem; }
        .batch-card { background: #212736; padding: 1.5rem; border-radius: 8px; border: 1px solid #394260; cursor: pointer; transition: 0.2s; text-decoration: none; color: inherit; }
        .batch-card:hover { border-color: #769ff0; transform: translateY(-4px); }
    </style>
</head>
<body>
    <div class="main-content">
        <h1>Gishur Ny Mockup Factory</h1>
        
        <div class="factory-panel">
            <div id="form-container">
                <form hx-post="/generate" hx-swap="none" onsubmit="clearFeed()">
                    <div id="simple-form">
                        <div class="form-group">
                            <label>Prompt</label>
                            <input type="text" name="prompt" placeholder="e.g., A modern CUA debugger pane..." required>
                        </div>
                        <button type="button" class="btn" style="background: #414868; margin-bottom: 1rem;" onclick="toggleForm()">Show Detailed Config</button>
                    </div>
                    
                    <div id="detailed-form" style="display: none;">
                        <div class="form-group">
                            <label>Candidate Count</label>
                            <input type="number" name="count" value="5" min="1" max="20">
                        </div>
                        <div class="form-group">
                            <label>Validation Criteria</label>
                            <textarea name="criteria" rows="3">Must use Tokyo Night colors, must have a top menu bar, 16:9 ratio</textarea>
                        </div>
                        <button type="button" class="btn" style="background: #414868; margin-bottom: 1rem;" onclick="toggleForm()">Show Simple Prompt</button>
                    </div>
                    
                    <button type="submit" class="btn" style="width: 100%; font-size: 1.2rem; padding: 15px;">START GENERATION LOOP</button>
                </form>
            </div>
        </div>

        <h2 style="color: #769ff0;">Batch Archive</h2>
        <div class="batch-grid" hx-get="/" hx-select=".batch-grid > *" hx-trigger="load, every 10s">
            {{range .}}
            <a href="/batch/{{.ID}}" class="batch-card">
                <h3 style="margin-top: 0; color: #89ddff;">{{.Prompt}}</h3>
                <p style="font-size: 0.9rem; color: #565f89;">{{.CreatedAt.Format "Jan 02, 15:04"}} | {{.Count}} variants</p>
            </a>
            {{end}}
        </div>
    </div>

    <div class="live-feed">
        <div class="feed-header">LIVE ORCHESTRATOR FEED</div>
        <div id="feed-content">
            <div class="evt-SYSTEM">Waiting for generation trigger...</div>
        </div>
    </div>

    <script>
        function toggleForm() {
            const simple = document.getElementById('simple-form');
            const detailed = document.getElementById('detailed-form');
            if (simple.style.display === 'none') {
                simple.style.display = 'block';
                detailed.style.display = 'none';
            } else {
                simple.style.display = 'none';
                detailed.style.display = 'block';
            }
        }

        function clearFeed() {
            document.getElementById('feed-content').innerHTML = '<div class="evt-SYSTEM">Initializing connection...</div>';
        }

        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const ws = new WebSocket(protocol + '//' + window.location.host + '/ws');
        
        ws.onmessage = function(event) {
            const data = JSON.parse(event.data);
            const feed = document.getElementById('feed-content');
            const div = document.createElement('div');
            div.className = 'evt evt-' + data.type;
            const time = new Date(data.time).toLocaleTimeString([], {hour: '2-digit', minute:'2-digit', second:'2-digit'});
            div.innerText = '[' + time + '] ' + data.message;
            feed.appendChild(div);
            feed.scrollTop = feed.scrollHeight;
            
            if (data.message.includes("complete")) {
                htmx.trigger('.batch-grid', 'load');
            }
        };
    </script>
</body>
</html>
`

const batchHTML = `
<!DOCTYPE html>
<html>
<head>
    <title>Batch Details</title>
    <style>
        @font-face {
            font-family: 'Cascadia Code NF';
            src: local('Cascadia Code NF'), local('CascadiaCodeNF');
        }
        body { font-family: 'Cascadia Code NF', monospace; font-size: 16px; background: #1e2030; color: #c0caf5; display: flex; height: 100vh; margin: 0; overflow: hidden; }
        .grid { flex: 1; display: grid; grid-template-columns: repeat(auto-fill, minmax(350px, 1fr)); grid-auto-rows: min-content; gap: 2rem; padding: 2rem; overflow-y: auto; align-content: start; }
        .sidebar { width: 450px; background: #24283b; border-left: 1px solid #3b4261; padding: 2rem; overflow-y: auto; display: none; box-shadow: -4px 0 20px rgba(0,0,0,0.4); }
        .card { background: #212736; border: 1px solid #394260; border-radius: 8px; padding: 1rem; cursor: pointer; transition: all 0.25s cubic-bezier(0.4, 0, 0.2, 1); display: flex; flex-direction: column; }
        .card:hover { border-color: #769ff0; transform: translateY(-6px); box-shadow: 0 10px 30px rgba(0,0,0,0.5); }
        .card.approved { border-color: #c3e88d; border-width: 2px; }
        .img-container { width: 100%; aspect-ratio: 16 / 9; background: #1a1b26; border-radius: 4px; overflow: hidden; border: 1px solid #3b4261; }
        .card img { width: 100%; height: 100%; object-fit: contain; }
        .header { grid-column: 1 / -1; margin-bottom: 2rem; border-bottom: 2px solid #3b4261; padding-bottom: 1.5rem; }
        .header h1 { color: #89ddff; margin: 0.5rem 0 0 0; font-size: 2.5rem; }
        
        #zoom-modal { display: none; position: fixed; top:0; left:0; width:100%; height:100%; background: rgba(15,17,26,0.98); justify-content: center; align-items: center; z-index: 1000; backdrop-filter: blur(8px); }
        #zoom-modal img { max-width: 90%; max-height: 85%; box-shadow: 0 0 60px rgba(0,0,0,0.6); border: 2px solid #3b4261; border-radius: 8px; }
        
        .nav-btn { position: absolute; top: 50%; transform: translateY(-50%); background: rgba(121, 158, 240, 0.2); color: #89ddff; border: 1px solid #769ff0; font-size: 3rem; padding: 10px 20px; cursor: pointer; border-radius: 8px; transition: 0.2s; z-index: 1100; }
        .nav-btn:hover { background: rgba(121, 158, 240, 0.5); }
        #prev-btn { left: 30px; }
        #next-btn { right: 30px; }
        #close-zoom { position: absolute; top: 20px; right: 30px; color: #f07178; font-size: 3rem; cursor: pointer; font-weight: bold; }

        .status-badge { display: inline-block; padding: 6px 12px; border-radius: 20px; font-size: 0.85rem; font-weight: bold; text-transform: uppercase; letter-spacing: 0.1em; }
        .status-Approved { background: #c3e88d; color: #1e2030; }
        .status-Failed { background: #f07178; color: #1e2030; }

        .sidebar-btn { background: #769ff0; color: #1e2030; border: none; padding: 12px 24px; border-radius: 6px; cursor: pointer; font-weight: bold; width: 100%; margin-bottom: 2rem; font-family: 'Cascadia Code NF', monospace; font-size: 1.1rem; }
        .sidebar-btn:hover { background: #89ddff; }
        
        hr { border: 0; border-top: 1px solid #3b4261; margin: 2rem 0; }
    </style>
</head>
<body>
    <div class="grid">
        <div class="header">
            <a href="/" style="color: #769ff0; text-decoration: none; font-weight: bold; font-size: 1.2rem;">← BATCH COLLECTION</a>
            <h1>{{.Prompt}}</h1>
        </div>
        {{range $i, $res := .Results}}
        <div class="card {{if eq .ValidationStatus "Approved"}}approved{{end}}" onclick="showDetails({{$i}})">
            <div class="img-container">
                <img src="/output/{{$.ID}}/mockup_{{$i}}.svg">
            </div>
            <div style="margin-top: 1.5rem; display: flex; justify-content: space-between; align-items: center;">
                <span class="status-badge status-{{.ValidationStatus}}">{{.ValidationStatus}}</span>
                <span style="font-size: 0.9rem; color: #565f89; font-weight: bold;">{{.GeneratorModel}}</span>
            </div>
        </div>
        {{end}}
    </div>
    
    <div id="sidebar" class="sidebar">
        <h2 id="sb-title" style="color: #89ddff; margin-top: 0; font-size: 1.8rem;">Candidate Details</h2>
        <button class="sidebar-btn" onclick="zoom()">ZOOM INSPECTION</button>
        <div style="background: #1a1b26; padding: 1.5rem; border-radius: 8px; border: 1px solid #3b4261; margin-bottom: 2rem;">
            <p style="margin: 0 0 0.75rem 0;"><strong style="color: #769ff0;">GEN:</strong> <span id="sb-gen"></span></p>
            <p style="margin: 0;"><strong style="color: #769ff0;">STAT:</strong> <span id="sb-status"></span></p>
        </div>
        <h3 style="color: #bb9af7; border-bottom: 2px solid #3b4261; padding-bottom: 0.5rem; margin-bottom: 1rem;">Design Notes</h3>
        <p id="sb-notes" style="line-height: 1.8; font-size: 1rem; color: #a9b1d6;"></p>
        <h3 style="color: #bb9af7; border-bottom: 2px solid #3b4261; padding-bottom: 0.5rem; margin-bottom: 1rem;">Styles Considered</h3>
        <ul id="sb-styles" style="padding-left: 1.5rem; line-height: 1.8; color: #a9b1d6;"></ul>
        <h3 style="color: #bb9af7; border-bottom: 2px solid #3b4261; padding-bottom: 0.5rem; margin-bottom: 1rem;">Quorum Justification</h3>
        <pre id="sb-justification" style="white-space: pre-wrap; font-family: 'Cascadia Code NF', monospace; font-size: 0.95rem; background: #1a1b26; padding: 1.5rem; border-radius: 8px; border: 1px solid #3b4261; color: #9ece6a; line-height: 1.5;"></pre>
    </div>

    <div id="zoom-modal">
        <div id="close-zoom" onclick="closeZoom()">&times;</div>
        <div id="prev-btn" class="nav-btn" onclick="navigate(-1); event.stopPropagation();">&#8249;</div>
        <img id="zoom-img" onclick="event.stopPropagation()">
        <div id="next-btn" class="nav-btn" onclick="navigate(1); event.stopPropagation();">&#8250;</div>
    </div>

    <script>
        const results = {{.Results}};
        const batchID = {{.ID}};
        let currentIndex = -1;

        function showDetails(index) {
            const res = results[index];
            currentIndex = index;
            document.getElementById('sidebar').style.display = 'block';
            document.getElementById('sb-gen').innerText = res.generator_model;
            document.getElementById('sb-status').innerText = res.validation_status;
            document.getElementById('sb-notes').innerText = res.design_notes;
            document.getElementById('sb-justification').innerText = res.justification_analysis;
            
            const styleList = document.getElementById('sb-styles');
            styleList.innerHTML = '';
            res.styles_considered.forEach(s => {
                const li = document.createElement('li');
                li.innerText = s;
                styleList.appendChild(li);
            });

            // Highlight active card
            document.querySelectorAll('.card').forEach((c, i) => {
                c.style.borderColor = (i === index) ? '#769ff0' : '#394260';
                if (i === index && res.validation_status === 'Approved') c.style.borderColor = '#c3e88d';
            });
        }

        function zoom() {
            if (currentIndex === -1) return;
            updateZoomImg();
            document.getElementById('zoom-modal').style.display = 'flex';
        }

        function closeZoom() {
            document.getElementById('zoom-modal').style.display = 'none';
        }

        function navigate(dir) {
            currentIndex = (currentIndex + dir + results.length) % results.length;
            updateZoomImg();
            showDetails(currentIndex);
        }

        function updateZoomImg() {
            document.getElementById('zoom-img').src = "/output/" + batchID + "/mockup_" + currentIndex + ".svg";
        }

        document.addEventListener('keydown', (e) => {
            if (document.getElementById('zoom-modal').style.display === 'flex') {
                if (e.key === 'ArrowLeft') navigate(-1);
                if (e.key === 'ArrowRight') navigate(1);
                if (e.key === 'Escape') closeZoom();
            }
        });

        document.getElementById('zoom-modal').onclick = closeZoom;
    </script>
</body>
</html>
`

