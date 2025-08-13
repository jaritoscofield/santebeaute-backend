import { getWbot } from "../libs/wbot";
import Whatsapp from "../models/Whatsapp";
import logger from "../utils/logger";

export const checkWhatsAppReady = async (whatsappId: number): Promise<boolean> => {
  try {
    const wbot = await getWbot(whatsappId);
    
    // Verificar se a sessão está conectada
    if (!wbot || !wbot.ws || wbot.ws.readyState !== 1) {
      return false;
    }
    
    // Verificar se o usuário está autenticado
    if (!wbot.user || !wbot.user.id) {
      return false;
    }
    
    return true;
  } catch (error) {
    logger.warn(`WhatsApp ${whatsappId} not ready: ${error.message}`);
    return false;
  }
};

export const waitForWhatsAppReady = async (whatsappId: number, timeout = 30000): Promise<boolean> => {
  const startTime = Date.now();
  
  while (Date.now() - startTime < timeout) {
    if (await checkWhatsAppReady(whatsappId)) {
      return true;
    }
    
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  
  return false;
};
