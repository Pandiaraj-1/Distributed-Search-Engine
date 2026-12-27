# SearchX search modes

From the repository root, run `docker compose up -d --build --no-deps frontend` to update only the frontend. Open [SearchX](http://localhost:3000). The existing keyword API listens on localhost:8000. AI Search uses the separate authenticated agent on 127.0.0.1:8001 and the default allowed browser origins in [SECURITY.md](../SECURITY.md).

Web Search opens by default and retains its results while you use AI Search. To ask a question, select AI Search and paste only the value of SEARCHX_AI_TOKEN from the local ignored .env into the masked field. Never paste the database password, MCP credential or provider key. The UI keeps the token in component memory across mode switches. Clear it with Clear access token or refresh the tab. Do not use an untrusted frontend or shared machine. This local interface assumes the standard ports.

The AI form sends the question directly to the existing ask endpoint with top_k 2. It never submits questions to keyword autocomplete. The answer view shows status, the semantic retrieval method, measured elapsed time, numbered links and supporting excerpts. The ask endpoint uses semantic retrieval directly. No MCP trace or private model reasoning is displayed. Cancel aborts the browser request. A model already generating may continue on the server. Try Web Search if the agent is unavailable.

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
