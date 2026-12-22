import App from './App.svelte';
import { mount } from 'svelte';
import { installTextHistory } from './lib/utils/textHistory';
import './app.css';

const target = document.getElementById('app');

if (!target) {
  throw new Error('Failed to find root element');
}

installTextHistory(document);
const app = mount(App, { target });

export default app;
