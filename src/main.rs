use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    println!("Server: Chat Server Port 8080 par start ho gaya hai...");

    // Step 1: Ek Broadcast Channel banaya (Capacity: 16 messages)
    // tx = Sender (Message bhejne ke liye)
    let (tx, _rx) = broadcast::channel(16);

    // Step 2: Receptionist ko darwaze par bitha diya
    let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();

    // Step 3: Main Loop (Hamesha naye clients ka wait karega)
    loop {
        let (mut socket, addr) = listener.accept().await.unwrap();
        println!("Server: Naya user connect hua -> {}", addr);

        // Har naye user ke liye tx ki copy banayi aur naya rx (Receiver) banaya
        let tx_clone = tx.clone();
        let mut rx = tx_clone.subscribe();

        // Step 4: User ko Background Task (Cashier) ke hawale kar diya
        tokio::spawn(async move {
            // Data read karne ke liye khali dabba
            let mut buf = [0; 1024];

            // Task ka apna loop (Taake user baar baar message bhej sake)
            loop {
                // THE MAGIC: select! dono raston ka ek sath wait kar raha hai
                tokio::select! {
                    
                    // RASTA A: Agar is user ne TCP (Keyboard) se message bheja
                    result = socket.read(&mut buf) => {
                        let n = result.unwrap();
                        
                        // Agar n == 0 hai, matlab user ne connection kaat diya (offline ho gaya)
                        if n == 0 {
                            println!("Server: User {} offline ho gaya.", addr);
                            break; // Loop tod do, task khatam
                        }

                        // Bytes ko Text mein convert kiya
                        let msg = String::from_utf8_lossy(&buf[..n]);
                        
                        // Message ke shuru mein user ka address laga diya taake pata chale kisne bheja
                        let final_msg = format!("{}: {}", addr, msg);
                        
                        // Message ko Broadcast Channel mein daal diya (Sab ko bhej diya)
                        tx_clone.send(final_msg).unwrap();
                    }

                    // RASTA B: Agar Broadcast Channel mein kisi aur ka message aaya
                    result = rx.recv() => {
                        let msg = result.unwrap();
                        
                        // Wo message is user ki screen (TCP) par bhej diya
                        socket.write_all(msg.as_bytes()).await.unwrap();
                    }
                }
            }
        });
    }
}