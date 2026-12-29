import rawConfig from './instance.json';
import { instanceSchema } from '#lib/schemas/instance.js';

export const config = instanceSchema.parse(rawConfig);