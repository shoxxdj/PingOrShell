use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

struct Session {
    id: usize,
    stream: TcpStream,
    peer_addr: String,
    active: bool,
    connected_at: std::time::SystemTime,
}

struct HttpLog {
    timestamp: std::time::SystemTime,
    peer_addr: String,
    method: String,
    path: String,
}

type Sessions = Arc<Mutex<HashMap<usize, Session>>>;
type HttpLogs = Arc<Mutex<Vec<HttpLog>>>;

fn clear_screen() {
    print!("\x1B[2J\x1B[1;1H");
    std::io::stdout().flush().ok();
}

fn handle_client(
    mut stream: TcpStream,
    sessions: Sessions,
    session_id: usize,
    http_logs: HttpLogs,
) {
    let peer_addr = stream.peer_addr().unwrap().to_string();
    let mut buffer = [0u8; 1024];

    // Essayer de lire des données initiales avec un timeout court
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .ok();

    let initial_read = stream.read(&mut buffer);

    match initial_read {
        Ok(n) if n > 0 => {
            let request = String::from_utf8_lossy(&buffer[..n]);

            // Vérifier si c'est une requête HTTP
            if request.starts_with("GET")
                || request.starts_with("POST")
                || request.starts_with("PUT")
                || request.starts_with("HEAD")
            {
                // Parser la requête HTTP
                let lines: Vec<&str> = request.lines().collect();
                let first_line = lines.get(0).unwrap_or(&"");
                let parts: Vec<&str> = first_line.split_whitespace().collect();

                let method = parts.get(0).unwrap_or(&"GET").to_string();
                let path = parts.get(1).unwrap_or(&"/").to_string();

                // Logger la requête HTTP
                {
                    let mut logs = http_logs.lock().unwrap();
                    logs.push(HttpLog {
                        timestamp: std::time::SystemTime::now(),
                        peer_addr: peer_addr.clone(),
                        method,
                        path,
                    });

                    // Garder seulement les 20 dernières requêtes
                    if logs.len() > 20 {
                        logs.remove(0);
                    }
                }

                // Répondre avec "ok"
                let mut stream = stream;
                let response = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
                stream.write_all(response.as_bytes()).ok();
                stream.flush().ok();
                return;
            }
        }
        _ => {}
    }

    // Connexion TCP / reverse shell
    {
        let mut sessions_lock = sessions.lock().unwrap();
        sessions_lock.insert(
            session_id,
            Session {
                id: session_id,
                stream: stream.try_clone().unwrap(),
                peer_addr: peer_addr.clone(),
                active: true,
                connected_at: std::time::SystemTime::now(),
            },
        );
    }

    // Garder la connexion ouverte
    let mut buffer = [0u8; 4096];
    stream
        .set_read_timeout(Some(Duration::from_secs(3600)))
        .ok();

    loop {
        // Vérifier si la session est toujours active
        let is_active = {
            let sessions_lock = sessions.lock().unwrap();
            sessions_lock
                .get(&session_id)
                .map(|s| s.active)
                .unwrap_or(false)
        };

        if !is_active {
            break;
        }

        // Essayer de lire pour détecter une déconnexion
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(_) => thread::sleep(Duration::from_millis(100)),
            Err(_) => thread::sleep(Duration::from_millis(100)),
        }
    }

    // Supprimer la session
    {
        let mut sessions_lock = sessions.lock().unwrap();
        sessions_lock.remove(&session_id);
    }
}

fn interact_with_session(session_id: usize, sessions: Sessions) {
    let (mut stream, peer_addr) = {
        let sessions_lock = sessions.lock().unwrap();
        match sessions_lock.get(&session_id) {
            Some(session) => (
                session.stream.try_clone().unwrap(),
                session.peer_addr.clone(),
            ),
            None => {
                println!("\n❌ Session #{} introuvable\n", session_id);
                thread::sleep(Duration::from_secs(2));
                return;
            }
        }
    };

    clear_screen();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!(
        "║                    SESSION #{}                               ║",
        session_id
    );
    println!("╠══════════════════════════════════════════════════════════════╣");
    println!("║  Remote: {:<50} ║", peer_addr);
    println!("╠══════════════════════════════════════════════════════════════╣");
    println!("║  Tapez 'exit' pour revenir au menu                          ║");
    println!("╚══════════════════════════════════════════════════════════════╝\n");

    stream
        .set_read_timeout(Some(Duration::from_millis(50)))
        .ok();

    let (tx, rx) = std::sync::mpsc::channel();

    // Thread pour lire depuis le client
    let mut stream_clone = stream.try_clone().unwrap();
    let tx_clone = tx.clone();
    thread::spawn(move || {
        let mut buffer = [0u8; 4096];
        loop {
            match stream_clone.read(&mut buffer) {
                Ok(0) => {
                    tx_clone.send(None).ok();
                    break;
                }
                Ok(n) => {
                    let data = String::from_utf8_lossy(&buffer[..n]).to_string();
                    tx_clone.send(Some(data)).ok();
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                Err(_) => {
                    tx_clone.send(None).ok();
                    break;
                }
            }
        }
    });

    // Thread pour lire depuis stdin
    thread::spawn(move || {
        let stdin = std::io::stdin();
        loop {
            let mut input = String::new();
            match stdin.read_line(&mut input) {
                Ok(0) => break,
                Ok(_) => {
                    tx.send(Some(format!("CMD:{}", input))).ok();
                }
                Err(_) => break,
            }
        }
    });

    // Boucle principale
    loop {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(Some(data)) => {
                if data.starts_with("CMD:") {
                    let cmd = &data[4..];

                    // Vérifier commande exit
                    if cmd.trim() == "exit" {
                        break;
                    }

                    if stream.write_all(cmd.as_bytes()).is_err() {
                        println!("\n❌ Connexion perdue\n");
                        thread::sleep(Duration::from_secs(2));
                        break;
                    }
                    stream.flush().ok();
                } else {
                    // Données depuis le client
                    print!("{}", data);
                    std::io::stdout().flush().ok();
                }
            }
            Ok(None) => {
                println!("\n❌ Connexion fermée par le client\n");
                thread::sleep(Duration::from_secs(2));
                break;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(_) => break,
        }
    }
}

fn format_duration(duration: std::time::Duration) -> String {
    let secs = duration.as_secs();
    if secs < 60 {
        format!("{}s", secs)
    } else if secs < 3600 {
        format!("{}m {}s", secs / 60, secs % 60)
    } else {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn format_timestamp(time: std::time::SystemTime) -> String {
    match time.elapsed() {
        Ok(duration) => {
            let secs = duration.as_secs();
            if secs < 60 {
                format!("{}s ago", secs)
            } else if secs < 3600 {
                format!("{}m ago", secs / 60)
            } else {
                format!("{}h ago", secs / 3600)
            }
        }
        Err(_) => "now".to_string(),
    }
}

fn show_menu(sessions: Sessions, interface: &str, port: u16, http_logs: HttpLogs) {
    clear_screen();

    let sessions_lock = sessions.lock().unwrap();
    let logs = http_logs.lock().unwrap();

    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║          🚀 SERVEUR HTTP/TCP MULTI-SESSIONS 🚀              ║");
    println!("╠══════════════════════════════════════════════════════════════╣");
    println!(
        "║  Écoute     : {:<46} ║",
        format!("{}:{}", interface, port)
    );
    println!(
        "║  Requêtes HTTP : {:<43} ║",
        format!("{} reçues", logs.len())
    );
    println!("╚══════════════════════════════════════════════════════════════╝\n");

    // Afficher les sessions TCP
    if sessions_lock.is_empty() {
        println!("┌──────────────────────────────────────────────────────────────┐");
        println!("│  📭 Aucune session TCP active                                │");
        println!("└──────────────────────────────────────────────────────────────┘");
    } else {
        println!("┌────┬─────────────────────────┬──────────┬────────────────────┐");
        println!("│ ID │ Adresse IP              │ Status   │ Uptime             │");
        println!("├────┼─────────────────────────┼──────────┼────────────────────┤");

        let mut session_list: Vec<_> = sessions_lock.iter().collect();
        session_list.sort_by_key(|(id, _)| *id);

        for (id, session) in session_list {
            let uptime = session
                .connected_at
                .elapsed()
                .map(|d| format_duration(d))
                .unwrap_or_else(|_| "N/A".to_string());

            let status = if session.active {
                "🟢 ACTIVE"
            } else {
                "🔴 INACT."
            };

            println!(
                "│ {:<2} │ {:<23} │ {} │ {:<18} │",
                id, session.peer_addr, status, uptime
            );
        }
        println!("└────┴─────────────────────────┴──────────┴────────────────────┘");
    }

    // Afficher les requêtes HTTP récentes
    println!("\n┌──────────────────────────────────────────────────────────────┐");
    println!("│  📡 Requêtes HTTP récentes (20 dernières)                    │");
    println!("├──────────┬─────────────────────────┬────────┬─────────────────┤");
    println!("│ Quand    │ IP Source               │ Méthode│ Chemin          │");
    println!("├──────────┼─────────────────────────┼────────┼─────────────────┤");

    if logs.is_empty() {
        println!("│          │ Aucune requête HTTP reçue                           │");
    } else {
        // Afficher les 10 dernières requêtes
        let display_count = logs.len().min(10);
        for log in logs.iter().rev().take(display_count) {
            let timestamp = format_timestamp(log.timestamp);
            let path_truncated = if log.path.len() > 15 {
                format!("{}...", &log.path[..12])
            } else {
                log.path.clone()
            };

            println!(
                "│ {:<8} │ {:<23} │ {:<6} │ {:<15} │",
                timestamp, log.peer_addr, log.method, path_truncated
            );
        }
    }
    println!("└──────────┴─────────────────────────┴────────┴─────────────────┘");

    println!("\n┌──────────────────────────────────────────────────────────────┐");
    println!("│  Commandes disponibles:                                      │");
    println!("│  • use <numéro>  Interagir avec une session                 │");
    println!("│  • list          Rafraîchir l'affichage                     │");
    println!("│  • quit          Arrêter le serveur                         │");
    println!("└──────────────────────────────────────────────────────────────┘");
    print!("\n💀 > ");
    std::io::stdout().flush().ok();
}

fn main() {
    // Récupérer les arguments
    let args: Vec<String> = std::env::args().collect();

    let interface = if args.len() > 1 {
        args[1].clone()
    } else {
        "0.0.0.0".to_string()
    };

    let port = if args.len() > 2 {
        args[2].parse::<u16>().unwrap_or_else(|_| {
            eprintln!("❌ Port invalide, utilisation du port 80 par défaut");
            80
        })
    } else {
        80
    };

    let bind_addr = format!("{}:{}", interface, port);

    let listener = TcpListener::bind(&bind_addr).unwrap_or_else(|e| {
        eprintln!("❌ Impossible de bind sur {} - {}", bind_addr, e);
        if port < 1024 {
            eprintln!("⚠️  Les ports < 1024 nécessitent les privilèges root/admin");
        }
        std::process::exit(1);
    });

    let sessions: Sessions = Arc::new(Mutex::new(HashMap::new()));
    let sessions_clone = sessions.clone();
    let http_logs: HttpLogs = Arc::new(Mutex::new(Vec::new()));
    let http_logs_clone = http_logs.clone();
    let mut next_session_id = 1;

    // Thread pour accepter les connexions
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let session_id = next_session_id;
                    next_session_id += 1;
                    let sessions = sessions_clone.clone();
                    let http_logs = http_logs_clone.clone();

                    thread::spawn(move || {
                        handle_client(stream, sessions, session_id, http_logs);
                    });
                }
                Err(_) => {}
            }
        }
    });

    // Petite pause pour laisser le thread démarrer
    thread::sleep(Duration::from_millis(100));

    // Variable pour suivre si on est en session interactive
    let in_session = Arc::new(Mutex::new(false));
    let in_session_clone = in_session.clone();

    // Variables pour contrôler le rafraîchissement
    let should_refresh = Arc::new(Mutex::new(true));
    let should_refresh_clone = should_refresh.clone();

    // Thread pour rafraîchir l'affichage automatiquement
    let sessions_refresh = sessions.clone();
    let http_logs_refresh = http_logs.clone();
    let interface_clone = interface.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(2));

            // Ne rafraîchir que si autorisé et pas en session interactive
            let is_in_session = *in_session_clone.lock().unwrap();
            let can_refresh = *should_refresh_clone.lock().unwrap();

            if !is_in_session && can_refresh {
                show_menu(
                    sessions_refresh.clone(),
                    &interface_clone,
                    port,
                    http_logs_refresh.clone(),
                );
            }
        }
    });

    // Boucle interactive principale
    loop {
        // Marquer qu'on n'est pas en session
        *in_session.lock().unwrap() = false;

        // Activer le rafraîchissement
        *should_refresh.lock().unwrap() = true;

        show_menu(sessions.clone(), &interface, port, http_logs.clone());

        // Désactiver le rafraîchissement pendant la saisie
        *should_refresh.lock().unwrap() = false;

        let mut input = String::new();
        std::io::stdin().read_line(&mut input).ok();
        let cmd = input.trim();

        if cmd == "quit" {
            clear_screen();
            println!("\n👋 Arrêt du serveur...\n");
            break;
        } else if cmd == "list" || cmd.is_empty() {
            continue;
        } else if cmd.starts_with("use ") {
            let session_id_str = cmd.strip_prefix("use ").unwrap().trim();

            if let Ok(session_id) = session_id_str.parse::<usize>() {
                // Vérifier que la session existe
                let exists = {
                    let sessions_lock = sessions.lock().unwrap();
                    sessions_lock.contains_key(&session_id)
                };

                if exists {
                    // Marquer qu'on entre en session interactive
                    *in_session.lock().unwrap() = true;
                    interact_with_session(session_id, sessions.clone());
                } else {
                    clear_screen();
                    println!("\n❌ Session #{} introuvable\n", session_id);
                    thread::sleep(Duration::from_secs(2));
                }
            } else {
                clear_screen();
                println!("\n❌ Numéro de session invalide: '{}'\n", session_id_str);
                thread::sleep(Duration::from_secs(1));
            }
        } else {
            clear_screen();
            println!("\n❌ Commande invalide: '{}'\n", cmd);
            println!("💡 Utilisez 'use <numéro>' pour interagir avec une session\n");
            thread::sleep(Duration::from_secs(2));
        }
    }
}
