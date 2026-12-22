import App from './App.svelte';
import { mount } from 'svelte';
import { invoke, isTauri } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';
import { applyTextHistory, installTextHistory } from './lib/utils/textHistory';
import { showToast } from './lib/utils/toast';
import './app.css';

const target = document.getElementById('app');

if (!target) {
  throw new Error('Failed to find root element');
}

if (isTauri()) {
  installTextHistory(document, menu => {
    void invoke('show_text_menu', menu).catch(() => showToast('Could not open the edit menu.', 'error'));
  });
  void listen<boolean>('trivium:text-history', event => applyTextHistory(document, event.payload))
    .catch(() => showToast('Could not enable Undo and Redo in the edit menu.', 'error'));
} else {
  installTextHistory(document);
}
const app = mount(App, { target });

export default app;
