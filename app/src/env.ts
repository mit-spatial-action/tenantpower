import { defineEnvVars } from '@sveltejs/kit/env';

export const variables = defineEnvVars({
	MB_TOKEN: {
		public: true
	},
	API_TOKEN: {}
});