import { defineEnvVars } from '@sveltejs/kit/env';
import { z } from 'zod';

export const variables = defineEnvVars({
	MB_TOKEN: {
		public: true,
		schema: z.string()
	},
	API_KEY: {
		schema: z.string()
	},
	API_URL: {
		schema: z.url()
	},
});