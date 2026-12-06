# Apex GP multiplayer starter

This package adds private online rooms to the supplied Apex GP HTML game while keeping its existing Three.js racing engine.

## What's included

- `Apex_GP_Multiplayer.html` — modified game with a private-room interface, six-character codes, ready state, host race launch, and WebSocket state synchronisation.
- `apex-gp-multiplayer-server/server.js` — Node.js WebSocket server for room membership and state relay.
- `apex-gp-multiplayer-server/package.json` — server dependencies and start command.

## Deploy the server on Render's free tier

1. Create a GitHub repository named `apex-gp-multiplayer-server`.
2. Upload the contents of the `apex-gp-multiplayer-server` folder to the repository root (`server.js`, `package.json`, and `README.md`).
3. Sign in at [Render](https://render.com/) and choose **New → Web Service**.
4. Connect the repository.
5. Set **Build Command** to `npm install` and **Start Command** to `npm start`.
6. Choose the **Free** instance type and deploy.
7. Test `https://YOUR-SERVICE.onrender.com/health`. It should return JSON containing `"ok":true`.

## Connect the game to the server

1. Open `Apex_GP_Multiplayer.html` in a code editor.
2. Find `const APEX_MULTIPLAYER_SERVER = ...` near the end.
3. Replace `wss://YOUR-RENDER-SERVICE.onrender.com` with your actual Render hostname, keeping `wss://`.
4. Publish this HTML to the GitHub Pages repository as `index.html` (keep a backup of the original).
5. Open the published site in two separate browsers/devices. Create a room in one, copy the six-character code, and join from the other.

## How the first multiplayer version works

- The host runs the existing AI drivers and relays the full eight-car world state.
- Each guest locally simulates their own car and sends its state to the host.
- Other players and AI cars are displayed from smoothed network snapshots.
- Empty grid slots remain AI drivers.
- Only the host can launch the race; every connected driver must be ready.

## Limitations to know

- Render's free web services can sleep after inactivity, so the first connection may take a while to wake the server.
- This is a prototype relay, not an authoritative anti-cheat racing server. A determined client can falsify its own car state.
- Race simulation remains client-side. Network delay and packet loss can affect contact/collision consistency; the existing local collision and physics systems remain intact for locally simulated cars.
- The first version does not persist room history or player accounts.
