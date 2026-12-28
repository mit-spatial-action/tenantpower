import { sveltekit } from '@sveltejs/kit/vite';
import { defineConfig } from 'vite';
import { mdsvex } from 'mdsvex';
import adapter from '@sveltejs/adapter-node';

/** @type {import('@sveltejs/kit').Config} */
export default defineConfig({
	plugins: [
		sveltekit({
			extensions: ['.svelte', '.md', '.svx'],
			preprocess: [
				mdsvex({ extensions: ['.md', '.svx'] })
			],
			adapter: adapter()
		})
	],
	optimizeDeps: {
		include: ['mapbox-gl'],
	},
});
