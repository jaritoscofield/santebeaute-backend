import { getWbot } from "../libs/wbot";
import Whatsapp from "../models/Whatsapp";
import logger from "../utils/logger";

const GetWhatsappWbot = async (whatsapp: Whatsapp, retries = 3) => {
  for (let i = 0; i < retries; i++) {
    try {
      const wbot = await getWbot(whatsapp.id);
      
      // Verificação adicional de conectividade
      if (wbot && wbot.ws && wbot.ws.readyState === 1) {
        return wbot;
      }
      
      logger.warn(`WhatsApp session ${whatsapp.id} not ready, attempt ${i + 1}/${retries}`);
      
      if (i < retries - 1) {
        await new Promise(resolve => setTimeout(resolve, 1000 * (i + 1))); // Delay crescente
      }
    } catch (error) {
      logger.warn(`Failed to get WhatsApp session ${whatsapp.id}, attempt ${i + 1}/${retries}: ${error.message}`);
      
      if (i < retries - 1) {
        await new Promise(resolve => setTimeout(resolve, 1000 * (i + 1))); // Delay crescente
      }
    }
  }
  
  throw new Error(`WhatsApp session ${whatsapp.id} not available after ${retries} attempts`);
};

export default GetWhatsappWbot;
