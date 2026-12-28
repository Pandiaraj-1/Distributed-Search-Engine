# SearchX search modes

The production browser uses relative paths. Nginx sends only POST /api/ai/ask to the optional agent. It keeps keyword /api/ requests on the existing API. See the [deployment guide](../DEPLOYMENT.md#enable-ai) for same-project and separate-project configurations. Deploy the updated Compose network configuration with the frontend. Changing AGENT_PORT alone never changes the browser destination.

On Docker the fixed alias searchx-agent.invalid is resolved at request time via Docker DNS with a two-second cache. An absent, starting or restarting agent can briefly yield 503. Retry after readiness. A timeout returns 504. No host-loopback fallback is used. Connect and DNS limits are two seconds each, send timeout is five seconds and read timeout is 126 seconds. The browser retains its 130-second timeout. Nginx forwards the bearer, content type and Origin to the agent and sets a fixed Host. It does not forward cookies or client-supplied forwarding headers on this route. The agent still validates tokens and exact origins.

### Local React development

Start the local keyword API on localhost:8000. Run `npm ci` and `AGENT_PORT=8001 npm start` in frontend. The development proxy reads a numeric port between 1 and 65535 from the server environment and contacts only 127.0.0.1 on the development server. Use the correct trusted agent port, for example AGENT_PORT=18001. Invalid values disable the ask route. Restart the development server after changing the value. This setup is for local use only. Keep the dev server private and avoid placing secrets in React environment variables.

Web Search opens by default and retains its results while you use AI Search. To ask a question, select AI Search and paste only the value of SEARCHX_AI_TOKEN from the local ignored .env into the masked field. Never paste the database password, MCP credential or provider key. The UI keeps the token in component memory across mode switches. Clear it with Clear access token or refresh the tab. Do not use an untrusted frontend or shared machine.

The AI form sends the question to the same-origin ask endpoint with top_k 2. It never submits questions to keyword autocomplete. The answer view shows status, the semantic retrieval method, measured elapsed time, numbered links and supporting excerpts. The ask endpoint uses semantic retrieval directly. No MCP trace or private model reasoning is displayed. Cancel aborts the browser request. A model already generating may continue on the server. Try Web Search if the agent is unavailable.

See [evaluation and browser tests](../evaluation/README.md) for replay commands.

# Getting Started with Create React App

This project was bootstrapped with [Create React App](https://github.com/facebook/create-react-app).

## Available Scripts

In the project directory, you can run:

### `npm start`

Runs the app in the development mode.\
Open [http://localhost:3000](http://localhost:3000) to view it in the browser.

The page will reload if you make edits.\
You will also see any lint errors in the console.

### `npm test`

Launches the test runner in the interactive watch mode.\
See the section about [running tests](https://facebook.github.io/create-react-app/docs/running-tests) for more information.

### `npm run build`

Builds the app for production to the `build` folder.\
It correctly bundles React in production mode and optimizes the build for the best performance.

The build is minified and the filenames include the hashes.\
Your app is ready to be deployed!

See the section about [deployment](https://facebook.github.io/create-react-app/docs/deployment) for more information.

### `npm run eject`

**Note: this is a one-way operation. Once you `eject`, you can’t go back!**

If you aren’t satisfied with the build tool and configuration choices, you can `eject` at any time. This command will remove the single build dependency from your project.

Instead, it will copy all the configuration files and the transitive dependencies (webpack, Babel, ESLint, etc) right into your project so you have full control over them. All of the commands except `eject` will still work, but they will point to the copied scripts so you can tweak them. At this point you’re on your own.

You don’t have to ever use `eject`. The curated feature set is suitable for small and middle deployments, and you shouldn’t feel obligated to use this feature. However we understand that this tool wouldn’t be useful if you couldn’t customize it when you are ready for it.

## Learn More

You can learn more in the [Create React App documentation](https://facebook.github.io/create-react-app/docs/getting-started).

To learn React, check out the [React documentation](https://reactjs.org/).
